-- =============================================================================
-- 14 — Admin demo "mở hết": full plates on driver AMBIGUOUS; full phones for
-- staff vehicle list/detail/by-plate via SP_Chatbot_VehiclePhonesBatch.
-- Chatbot objects only. Does not alter CMS SPs/tables.
-- =============================================================================

SET NOCOUNT ON;
GO

-- Ambiguous identity rows: MaskedPlate column keeps its name but now stores
-- the full normalized plate (Admin demo). fn_Chatbot_MaskPlate is unused here.
CREATE OR ALTER FUNCTION dbo.fn_Chatbot_DriverResolveIdentity(
    @NormalizedPlate NVARCHAR(50),
    @PhoneLast4      NVARCHAR(4),
    @Cutoff          DATETIME
)
RETURNS @Result TABLE (
    MatchStatus NVARCHAR(20) NOT NULL,
    MatchCount  INT NOT NULL,
    MaskedPlate NVARCHAR(50) NULL,
    TargetId    INT NULL
)
AS
BEGIN
    DECLARE @PrevFloor DATETIME = DATEADD(MINUTE, -5, DATEADD(DAY, -1, @Cutoff));
    DECLARE @Plate NVARCHAR(50) = dbo.fn_Chatbot_NormalizePlate(@NormalizedPlate);
    DECLARE @Phone NVARCHAR(4) = NULLIF(LEFT(dbo.fn_Chatbot_DigitsOnly(ISNULL(@PhoneLast4, N'')), 4), N'');
    IF (@Phone IS NOT NULL AND LEN(@Phone) <> 4) SET @Phone = NULL;

    DECLARE @HasPlate BIT = CASE WHEN @Plate <> N'' THEN 1 ELSE 0 END;
    DECLARE @HasPhone BIT = CASE WHEN @Phone IS NOT NULL THEN 1 ELSE 0 END;
    IF (@HasPlate = 0 AND @HasPhone = 0) RETURN;

    DECLARE @MatchCount INT = 0;
    DECLARE @TargetId INT = NULL;

    IF (@HasPlate = 1)
    BEGIN
        SELECT TOP (1) @TargetId = V.Id
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        WHERE dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber) = @Plate
          AND V.RegisterDateOnline >= @PrevFloor
          AND (@HasPhone = 0 OR RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @Phone)
        ORDER BY V.RegisterDateOnline DESC, V.Id DESC;

        IF (@TargetId IS NOT NULL)
            INSERT INTO @Result (MatchStatus, MatchCount, MaskedPlate, TargetId)
            VALUES (N'found', 1, NULL, @TargetId);
        RETURN;
    END

    DECLARE @Plates TABLE (NormPlate NVARCHAR(50) NOT NULL PRIMARY KEY);

    INSERT INTO @Plates (NormPlate)
    SELECT DISTINCT dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber)
    FROM dbo.VehicleInspection AS V WITH (NOLOCK)
    WHERE RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @Phone
      AND V.RegisterDateOnline >= @PrevFloor;

    SELECT @MatchCount = COUNT(*) FROM @Plates;

    IF (@MatchCount > 1)
    BEGIN
        INSERT INTO @Result (MatchStatus, MatchCount, MaskedPlate, TargetId)
        SELECT N'ambiguous', @MatchCount, NormPlate, NULL
        FROM @Plates;
        RETURN;
    END

    IF (@MatchCount = 1)
    BEGIN
        SELECT TOP (1) @TargetId = V.Id
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        WHERE RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @Phone
          AND V.RegisterDateOnline >= @PrevFloor
        ORDER BY V.RegisterDateOnline DESC, V.Id DESC;

        IF (@TargetId IS NOT NULL)
            INSERT INTO @Result (MatchStatus, MatchCount, MaskedPlate, TargetId)
            VALUES (N'found', 1, NULL, @TargetId);
        RETURN;
    END

    DELETE FROM @Plates;
    INSERT INTO @Plates (NormPlate)
    SELECT DISTINCT dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber)
    FROM dbo.VehicleInspection AS V WITH (NOLOCK)
    WHERE RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @Phone
      AND V.RegisterDateOnline >= DATEADD(DAY, -7, @PrevFloor)
      AND V.VehicleWeighingTimeComplete IS NULL;

    SELECT @MatchCount = COUNT(*) FROM @Plates;

    IF (@MatchCount > 1)
    BEGIN
        INSERT INTO @Result (MatchStatus, MatchCount, MaskedPlate, TargetId)
        SELECT N'ambiguous', @MatchCount, NormPlate, NULL
        FROM @Plates;
        RETURN;
    END

    SELECT TOP (1) @TargetId = V.Id
    FROM dbo.VehicleInspection AS V WITH (NOLOCK)
    WHERE RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @Phone
    ORDER BY
        CASE WHEN V.VehicleWeighingTimeComplete IS NULL THEN 0 ELSE 1 END,
        V.RegisterDateOnline DESC,
        V.Id DESC;

    IF (@TargetId IS NOT NULL)
        INSERT INTO @Result (MatchStatus, MatchCount, MaskedPlate, TargetId)
        VALUES (N'found', 1, NULL, @TargetId);

    RETURN;
END
GO

-- Overlay full PhoneNumber from VehicleInspection (CMS board SPs may mask).
CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_VehiclePhonesBatch
    @Ids NVARCHAR(MAX)
AS
BEGIN
    SET NOCOUNT ON;

    ;WITH Ids AS (
        SELECT DISTINCT TRY_CAST(LTRIM(RTRIM(value)) AS INT) AS VehicleInspectionId
        FROM STRING_SPLIT(@Ids, ',')
        WHERE LTRIM(RTRIM(value)) <> N''
          AND TRY_CAST(LTRIM(RTRIM(value)) AS INT) IS NOT NULL
    )
    SELECT
        i.VehicleInspectionId,
        V.PhoneNumber
    FROM Ids AS i
    LEFT JOIN dbo.VehicleInspection AS V WITH (NOLOCK) ON V.Id = i.VehicleInspectionId
    ORDER BY i.VehicleInspectionId;
END
GO

GRANT EXECUTE ON dbo.SP_Chatbot_VehiclePhonesBatch TO chatbot_reader;
GO

PRINT N'14_alter_chatbot_open_unmask applied.';
GO
