-- SP_Chatbot_TroughsBoard
-- Troughs 1–9 with current vehicle (not Hoàn thành / Bỏ lượt).
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_TroughsBoard
    @Cutoff DATETIME,
    @Top    INT = 200
AS
BEGIN
    SET NOCOUNT ON;

    IF (@Top IS NULL OR @Top < 1) SET @Top = 200;
    IF (@Top > 500) SET @Top = 500;

    DECLARE @PrevFloor DATETIME = DATEADD(MINUTE, -5, DATEADD(DAY, -1, @Cutoff));

    ;WITH Occupied AS (
        SELECT
            V.TroughType AS TroughNumber,
            V.VehicleNumber,
            ISNULL(V.LoadingOrder, V.RecordNumber) AS QueueNumber,
            V.VehicleTroughStatus AS TroughStatus,
            ac.Description AS TroughStatusLabelVi,
            COALESCE(V.VehicleTroughTimeComeIn, V.TimeCallVehicleTroughTimeComeIn, V.VehicleWeighingTimeComeOut) AS StatusSince,
            1 AS IsOccupied,
            ROW_NUMBER() OVER (PARTITION BY V.TroughType ORDER BY V.TimeCallVehicleTroughTimeComeIn DESC, V.Id DESC) AS Rn
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        LEFT JOIN dbo.AllCode AS ac WITH (NOLOCK)
            ON ac.Type = N'VEHICLETROUGH_STATUS' AND ac.CodeValue = V.VehicleTroughStatus
        WHERE V.TroughType BETWEEN 1 AND 9
          AND V.RegisterDateOnline >= @PrevFloor
          AND (V.VehicleTroughStatus IS NULL OR V.VehicleTroughStatus NOT IN (0, 4)) -- not Hoàn thành / Bỏ lượt
    )
    SELECT TOP (@Top)
        T.TroughNumber,
        O.VehicleNumber,
        O.QueueNumber,
        O.TroughStatus,
        O.TroughStatusLabelVi,
        O.StatusSince,
        CASE WHEN O.TroughNumber IS NULL THEN 0 ELSE 1 END AS IsOccupied
    FROM (VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9)) AS T(TroughNumber)
    LEFT JOIN Occupied AS O ON O.TroughNumber = T.TroughNumber AND O.Rn = 1
    ORDER BY T.TroughNumber;
END
GO
