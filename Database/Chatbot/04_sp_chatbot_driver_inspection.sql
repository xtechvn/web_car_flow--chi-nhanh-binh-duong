-- SP_Chatbot_DriverInspection
-- Identity via fn_Chatbot_DriverResolveIdentity (plate | phone4 | both).
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_DriverInspection
    @NormalizedPlate NVARCHAR(50) = NULL,
    @PhoneLast4      NVARCHAR(4)  = NULL,
    @Cutoff          DATETIME,
    @BusinessDate    DATE,
    @Top             INT = 50
AS
BEGIN
    SET NOCOUNT ON;

    IF (@Top IS NULL OR @Top < 1) SET @Top = 50;
    IF (@Top > 200) SET @Top = 200;

    DECLARE @Today DATE = CAST(GETDATE() AS DATE);

    IF EXISTS (
        SELECT 1 FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
        WHERE R.MatchStatus = N'ambiguous')
    BEGIN
        SELECT TOP (@Top)
            R.MatchStatus,
            R.MatchCount,
            R.MaskedPlate,
            CAST(NULL AS INT) AS Id,
            CAST(NULL AS DATETIME) AS ExpirationDate,
            CAST(NULL AS INT) AS Status
        FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
        WHERE R.MatchStatus = N'ambiguous'
        ORDER BY R.MaskedPlate;
        RETURN;
    END

    DECLARE @TargetId INT =
        (SELECT TOP (1) R.TargetId
         FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
         WHERE R.MatchStatus = N'found' AND R.TargetId IS NOT NULL);

    IF (@TargetId IS NULL) RETURN;

    ;WITH Target AS (
        SELECT TOP (1) V.Id, V.VehicleNumber
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        WHERE V.Id = @TargetId
    ),
    LatestInsp AS (
        SELECT TOP (1) I.ExpirationDate
        FROM dbo.Inspection AS I WITH (NOLOCK)
        INNER JOIN Target AS T
            ON dbo.fn_Chatbot_NormalizePlate(I.VehicleNumber) = dbo.fn_Chatbot_NormalizePlate(T.VehicleNumber)
        ORDER BY I.ExpirationDate DESC, I.Id DESC
    )
    SELECT TOP (@Top)
        N'found' AS MatchStatus,
        1 AS MatchCount,
        CAST(NULL AS NVARCHAR(50)) AS MaskedPlate,
        T.Id,
        L.ExpirationDate,
        CASE
            WHEN L.ExpirationDate IS NULL THEN 1
            WHEN CAST(L.ExpirationDate AS DATE) < @Today THEN 4
            WHEN DATEDIFF(DAY, @Today, CAST(L.ExpirationDate AS DATE)) <= 7 THEN 3
            ELSE 2
        END AS Status
    FROM Target AS T
    LEFT JOIN LatestInsp AS L ON 1 = 1;
END
GO
