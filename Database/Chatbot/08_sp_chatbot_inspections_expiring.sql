-- SP_Chatbot_InspectionsExpiring
-- Vehicles on current business-date window with inspection expiring/expired.
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_InspectionsExpiring
    @Cutoff DATETIME,
    @Days   INT = 7,
    @Top    INT = 200
AS
BEGIN
    SET NOCOUNT ON;

    IF (@Days IS NULL OR @Days < 1) SET @Days = 7;
    IF (@Days > 90) SET @Days = 90;
    IF (@Top IS NULL OR @Top < 1) SET @Top = 200;
    IF (@Top > 500) SET @Top = 500;

    DECLARE @PrevFloor DATETIME = DATEADD(MINUTE, -5, DATEADD(DAY, -1, @Cutoff));
    DECLARE @Today DATE = CAST(GETDATE() AS DATE);

    ;WITH LatestInsp AS (
        SELECT
            dbo.fn_Chatbot_NormalizePlate(I.VehicleNumber) AS PlateKey,
            I.ExpirationDate,
            ROW_NUMBER() OVER (
                PARTITION BY dbo.fn_Chatbot_NormalizePlate(I.VehicleNumber)
                ORDER BY I.ExpirationDate DESC, I.Id DESC
            ) AS Rn
        FROM dbo.Inspection AS I WITH (NOLOCK)
    )
    SELECT TOP (@Top)
        V.Id AS VehicleId,
        V.VehicleNumber,
        V.RecordNumber,
        L.ExpirationDate,
        CASE
            WHEN L.ExpirationDate IS NULL THEN 1
            WHEN CAST(L.ExpirationDate AS DATE) < @Today THEN 4
            WHEN DATEDIFF(DAY, @Today, CAST(L.ExpirationDate AS DATE)) <= @Days THEN 3
            ELSE 2
        END AS Status
    FROM dbo.VehicleInspection AS V WITH (NOLOCK)
    INNER JOIN LatestInsp AS L
        ON L.PlateKey = dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber) AND L.Rn = 1
    WHERE V.RegisterDateOnline >= @PrevFloor
      AND V.RegisterDateOnline <= DATEADD(DAY, 1, @Cutoff)
      AND (
            CAST(L.ExpirationDate AS DATE) < @Today
         OR DATEDIFF(DAY, @Today, CAST(L.ExpirationDate AS DATE)) <= @Days
      )
    ORDER BY L.ExpirationDate ASC, V.Id DESC;
END
GO
