-- =============================================================================
-- 15 — SP_Chatbot_VehicleAudio
-- Read-only audio links for a plate / trip / calendar day.
-- NEW object only — does not alter CMS SPs or tables.
-- =============================================================================

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_VehicleAudio
    @Plate                NVARCHAR(50) = NULL,
    @VehicleInspectionId  INT = NULL,
    @Date                 DATE = NULL,
    @Top                  INT = 20
AS
BEGIN
    SET NOCOUNT ON;

    IF (@Top IS NULL OR @Top < 1) SET @Top = 20;
    IF (@Top > 100) SET @Top = 100;

    DECLARE @NormPlate NVARCHAR(50) = dbo.fn_Chatbot_NormalizePlate(@Plate);
    IF (@NormPlate = N'') SET @NormPlate = NULL;

    IF (@NormPlate IS NULL AND (@VehicleInspectionId IS NULL OR @VehicleInspectionId <= 0) AND @Date IS NULL)
        RETURN;

    -- Resolve plate from id when plate not provided
    IF (@NormPlate IS NULL AND @VehicleInspectionId IS NOT NULL AND @VehicleInspectionId > 0)
    BEGIN
        SELECT TOP (1) @NormPlate = dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber)
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        WHERE V.Id = @VehicleInspectionId;
    END

    DECLARE @DayStart DATETIME = NULL;
    DECLARE @DayEnd DATETIME = NULL;
    IF (@Date IS NOT NULL)
    BEGIN
        SET @DayStart = CAST(@Date AS DATETIME);
        SET @DayEnd = DATEADD(DAY, 1, @DayStart);
    END

    -- Result set 1: trips (VehicleInspection current links)
    SELECT TOP (@Top)
        V.Id AS VehicleInspectionId,
        V.VehicleNumber AS Plate,
        V.RegisterDateOnline,
        V.AudioPath AS ScaleAudioUrl,
        V.AudioPathMang AS TroughAudioUrl,
        V.TroughType AS TroughNo,
        A.Description AS TroughNumberAudioUrl
    FROM dbo.VehicleInspection AS V WITH (NOLOCK)
    LEFT JOIN dbo.AllCode AS A WITH (NOLOCK)
        ON A.[Type] = N'TROUGH_AUDIO'
       AND A.CodeValue = V.TroughType
    WHERE
        (@VehicleInspectionId IS NULL OR @VehicleInspectionId <= 0 OR V.Id = @VehicleInspectionId)
        AND (
            @NormPlate IS NULL
            OR dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber) = @NormPlate
        )
        AND (
            @DayStart IS NULL
            OR (V.RegisterDateOnline >= @DayStart AND V.RegisterDateOnline < @DayEnd)
        )
    ORDER BY V.RegisterDateOnline DESC, V.Id DESC;

    -- Result set 2: VehicleAudio history for normalised plate
    SELECT TOP (@Top)
        H.Id,
        H.PlateNumber AS Plate,
        H.AudioPath AS Url,
        CASE
            WHEN CHARINDEX(N'_mang', LOWER(ISNULL(H.AudioPath, N''))) > 0 THEN N'trough'
            ELSE N'scale'
        END AS Kind,
        CASE
            WHEN CHARINDEX(N'audio', LOWER(ISNULL(H.FileName, N''))) = 1
             AND CHARINDEX(N'_', H.FileName, 6) > 6
            THEN TRY_CAST(
                SUBSTRING(H.FileName, 6, CHARINDEX(N'_', H.FileName, 6) - 6) AS INT
            )
            ELSE NULL
        END AS SourceInspectionId,
        H.CreatedAt
    FROM (
        SELECT
            A.Id,
            A.PlateNumber,
            A.AudioPath,
            A.CreatedAt,
            CASE
                WHEN CHARINDEX(N'/', REVERSE(REPLACE(ISNULL(A.AudioPath, N''), N'\', N'/'))) > 0
                THEN RIGHT(
                    REPLACE(A.AudioPath, N'\', N'/'),
                    CHARINDEX(N'/', REVERSE(REPLACE(A.AudioPath, N'\', N'/'))) - 1
                )
                ELSE A.AudioPath
            END AS FileName
        FROM dbo.VehicleAudio AS A WITH (NOLOCK)
        WHERE @NormPlate IS NOT NULL
          AND dbo.fn_Chatbot_NormalizePlate(A.PlateNumber) = @NormPlate
    ) AS H
    ORDER BY H.CreatedAt DESC, H.Id DESC;

    -- Result set 3: fixed trough-number clips (AllCode TROUGH_AUDIO)
    SELECT
        A.CodeValue AS TroughNo,
        A.Description AS AudioUrl
    FROM dbo.AllCode AS A WITH (NOLOCK)
    WHERE A.[Type] = N'TROUGH_AUDIO'
    ORDER BY A.CodeValue;
END
GO

GRANT EXECUTE ON dbo.SP_Chatbot_VehicleAudio TO chatbot_reader;
GO

PRINT N'15_sp_chatbot_vehicle_audio applied.';
GO
