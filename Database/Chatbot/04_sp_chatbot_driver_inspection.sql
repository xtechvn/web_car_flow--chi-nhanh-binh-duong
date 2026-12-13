-- SP_Chatbot_DriverInspection
-- Inspection expiry + status codes 1–4 (match InspectionRepository.ResolveInspectionStatusCode).
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_DriverInspection
    @NormalizedPlate NVARCHAR(50),
    @PhoneLast4      CHAR(4),
    @Cutoff          DATETIME,
    @BusinessDate    DATE,
    @Top             INT = 50
AS
BEGIN
    SET NOCOUNT ON;

    IF (@Top IS NULL OR @Top < 1) SET @Top = 50;
    IF (@Top > 200) SET @Top = 200;

    DECLARE @PrevFloor DATETIME = DATEADD(MINUTE, -5, DATEADD(DAY, -1, @Cutoff));
    DECLARE @Today DATE = CAST(GETDATE() AS DATE);

    ;WITH Target AS (
        SELECT TOP (1) V.Id, V.VehicleNumber
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        WHERE dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber) = @NormalizedPlate
          AND RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @PhoneLast4
          AND V.RegisterDateOnline >= @PrevFloor
        ORDER BY V.RegisterDateOnline DESC, V.Id DESC
    ),
    LatestInsp AS (
        SELECT TOP (1)
            I.ExpirationDate
        FROM dbo.Inspection AS I WITH (NOLOCK)
        INNER JOIN Target AS T ON dbo.fn_Chatbot_NormalizePlate(I.VehicleNumber) = dbo.fn_Chatbot_NormalizePlate(T.VehicleNumber)
        ORDER BY I.ExpirationDate DESC, I.Id DESC
    )
    SELECT TOP (@Top)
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
