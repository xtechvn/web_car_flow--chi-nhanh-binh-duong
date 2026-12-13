-- SP_Chatbot_DriverQueuePosition
-- Vehicles ahead in same stage/list + estimated wait from today's averages.
-- Formula (documented for API):
--   estimatedWaitMinutes = vehiclesAhead * avgMinutesPerVehicle
--   avgMinutesPerVehicle = AVG(stage duration minutes) for completed peers same stage today
--   NULL estimate when SampleCount < 3
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_DriverQueuePosition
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

    ;WITH Target AS (
        SELECT TOP (1)
            V.Id,
            V.RecordNumber,
            V.LoadingOrder,
            V.RegisterDateOnline,
            V.VehicleArrivalDate,
            V.VehicleStatus,
            V.LoadingStatus,
            V.VehicleWeighingType,
            V.VehicleWeighedstatus,
            V.TroughType,
            V.VehicleTroughStatus,
            V.VehicleWeighingStatus,
            V.VehicleWeighingTimeComeIn,
            V.VehicleTroughTimeComeIn,
            V.ProcessingIsLoadingDate,
            V.LoadType,
            CASE WHEN V.RegisterDateOnline > @Cutoff THEN N'registered_online' ELSE N'at_factory' END AS ListKind,
            CASE
                WHEN V.VehicleWeighingStatus IN (0, 1) THEN N'B6'
                WHEN V.TroughType IS NOT NULL
                  OR (V.VehicleTroughStatus IS NOT NULL AND V.VehicleTroughStatus <> 3)
                  OR V.VehicleTroughTimeComeIn IS NOT NULL THEN N'B5'
                WHEN V.VehicleWeighedstatus = 0 THEN N'B4'
                WHEN V.VehicleWeighingType = 0 OR V.VehicleWeighingTimeComeIn IS NOT NULL THEN N'B3'
                WHEN V.LoadingStatus = 0 OR V.LoadType IS NOT NULL OR V.ProcessingIsLoadingDate IS NOT NULL THEN N'B2'
                WHEN V.VehicleStatus IN (0, 2) OR V.VehicleArrivalDate IS NOT NULL THEN N'B1'
                ELSE N'registered'
            END AS CurrentStage
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        WHERE dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber) = @NormalizedPlate
          AND RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @PhoneLast4
          AND V.RegisterDateOnline >= @PrevFloor
        ORDER BY V.RegisterDateOnline DESC, V.Id DESC
    ),
    Peers AS (
        SELECT
            V.Id,
            V.RegisterDateOnline,
            V.VehicleArrivalDate,
            CASE WHEN V.RegisterDateOnline > @Cutoff THEN N'registered_online' ELSE N'at_factory' END AS ListKind,
            CASE
                WHEN V.VehicleWeighingStatus IN (0, 1) THEN N'B6'
                WHEN V.TroughType IS NOT NULL
                  OR (V.VehicleTroughStatus IS NOT NULL AND V.VehicleTroughStatus <> 3)
                  OR V.VehicleTroughTimeComeIn IS NOT NULL THEN N'B5'
                WHEN V.VehicleWeighedstatus = 0 THEN N'B4'
                WHEN V.VehicleWeighingType = 0 OR V.VehicleWeighingTimeComeIn IS NOT NULL THEN N'B3'
                WHEN V.LoadingStatus = 0 OR V.LoadType IS NOT NULL OR V.ProcessingIsLoadingDate IS NOT NULL THEN N'B2'
                WHEN V.VehicleStatus IN (0, 2) OR V.VehicleArrivalDate IS NOT NULL THEN N'B1'
                ELSE N'registered'
            END AS CurrentStage,
            /* stage duration proxy: arrival → trough out or weigh complete */
            CASE
                WHEN V.VehicleWeighingTimeComplete IS NOT NULL AND V.VehicleArrivalDate IS NOT NULL
                    THEN DATEDIFF(MINUTE, V.VehicleArrivalDate, V.VehicleWeighingTimeComplete)
                WHEN V.VehicleTroughTimeComeOut IS NOT NULL AND V.VehicleArrivalDate IS NOT NULL
                    THEN DATEDIFF(MINUTE, V.VehicleArrivalDate, V.VehicleTroughTimeComeOut)
                ELSE NULL
            END AS DurationMinutes
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        WHERE V.RegisterDateOnline >= @PrevFloor
          AND V.RegisterDateOnline <= DATEADD(DAY, 1, @Cutoff)
    )
    SELECT TOP (@Top)
        T.Id,
        (
            SELECT COUNT(*)
            FROM Peers AS P
            WHERE P.CurrentStage = T.CurrentStage
              AND P.ListKind = T.ListKind
              AND P.Id <> T.Id
              AND ISNULL(P.VehicleArrivalDate, P.RegisterDateOnline) < ISNULL(T.VehicleArrivalDate, T.RegisterDateOnline)
        ) AS VehiclesAhead,
        (
            SELECT AVG(CAST(P.DurationMinutes AS FLOAT))
            FROM Peers AS P
            WHERE P.CurrentStage = T.CurrentStage
              AND P.DurationMinutes IS NOT NULL
              AND P.DurationMinutes BETWEEN 1 AND 480
        ) AS AvgMinutesPerVehicle,
        (
            SELECT COUNT(*)
            FROM Peers AS P
            WHERE P.CurrentStage = T.CurrentStage
              AND P.DurationMinutes IS NOT NULL
              AND P.DurationMinutes BETWEEN 1 AND 480
        ) AS SampleCount,
        CASE
            WHEN (
                SELECT COUNT(*)
                FROM Peers AS P
                WHERE P.CurrentStage = T.CurrentStage
                  AND P.DurationMinutes IS NOT NULL
                  AND P.DurationMinutes BETWEEN 1 AND 480
            ) < 3 THEN NULL
            ELSE CAST(ROUND(
                (
                    SELECT COUNT(*)
                    FROM Peers AS P
                    WHERE P.CurrentStage = T.CurrentStage
                      AND P.ListKind = T.ListKind
                      AND P.Id <> T.Id
                      AND ISNULL(P.VehicleArrivalDate, P.RegisterDateOnline) < ISNULL(T.VehicleArrivalDate, T.RegisterDateOnline)
                )
                *
                (
                    SELECT AVG(CAST(P.DurationMinutes AS FLOAT))
                    FROM Peers AS P
                    WHERE P.CurrentStage = T.CurrentStage
                      AND P.DurationMinutes IS NOT NULL
                      AND P.DurationMinutes BETWEEN 1 AND 480
                )
            , 0) AS INT)
        END AS EstimatedWaitMinutes,
        T.CurrentStage,
        T.ListKind,
        ISNULL(T.LoadingOrder, T.RecordNumber) AS RecordNumber
    FROM Target AS T;
END
GO
