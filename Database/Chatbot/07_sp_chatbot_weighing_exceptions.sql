-- SP_Chatbot_WeighingExceptions
-- Vehicles with weigh result "Thiếu hàng", "PM REVIEWED", or over inspection load limit.
-- Mirrors CartoFactoryModel.WeightApproveStatus / CheckLoadWeight < 0.
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_WeighingExceptions
    @BusinessDate DATE,
    @Cutoff       DATETIME,
    @Top          INT = 200
AS
BEGIN
    SET NOCOUNT ON;

    IF (@Top IS NULL OR @Top < 1) SET @Top = 200;
    IF (@Top > 500) SET @Top = 500;

    DECLARE @PrevFloor DATETIME = DATEADD(MINUTE, -5, DATEADD(DAY, -1, @Cutoff));

    ;WITH Base AS (
        SELECT
            V.Id,
            V.VehicleNumber,
            V.RecordNumber,
            V.LoadingOrder,
            V.CustomerName,
            V.GoodsType,
            V.NetWeightRepeat,
            V.NetWeightTruck,
            V.VehicleWeightOut,
            ISNULL(I.VehicleWeightMax, 0) AS VehicleWeightMax,
            (
                SELECT ISNULL(SUM(o.NetWeight), 0)
                FROM dbo.VehicleInspectionObd AS link WITH (NOLOCK)
                INNER JOIN dbo.ObdConfig AS o WITH (NOLOCK) ON o.ObdId = link.ObdId
                WHERE link.VehicleInspectionId = V.Id
            ) AS ObdNetWeightTotal,
            (
                SELECT SUM(o.TotalWeight)
                FROM dbo.VehicleInspectionObd AS link WITH (NOLOCK)
                INNER JOIN dbo.ObdConfig AS o WITH (NOLOCK) ON o.ObdId = link.ObdId
                WHERE link.VehicleInspectionId = V.Id
                  AND o.TotalWeight IS NOT NULL
            ) AS ObdTotalWeightSum
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        OUTER APPLY (
            SELECT TOP (1) I.VehicleWeightMax
            FROM dbo.Inspection AS I WITH (NOLOCK)
            WHERE dbo.fn_Chatbot_NormalizePlate(I.VehicleNumber) = dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber)
            ORDER BY I.ExpirationDate DESC, I.Id DESC
        ) AS I
        WHERE V.RegisterDateOnline >= @PrevFloor
          AND V.RegisterDateOnline <= DATEADD(DAY, 1, @Cutoff)
          AND V.VehicleWeighingStatus = 0 -- đã cân ra
    ),
    Calc AS (
        SELECT
            B.*,
            (B.VehicleWeightMax - B.ObdNetWeightTotal) AS CheckLoadWeight,
            CASE
                WHEN B.ObdTotalWeightSum IS NULL THEN NULL
                ELSE B.ObdTotalWeightSum - B.ObdNetWeightTotal
            END AS TheoreticalTare,
            CASE
                WHEN B.VehicleWeightOut IS NULL THEN NULL
                ELSE B.VehicleWeightOut - B.ObdNetWeightTotal
            END AS ActualTare
        FROM Base AS B
    ),
    Diff AS (
        SELECT
            C.*,
            CASE
                WHEN C.ActualTare IS NULL OR C.TheoreticalTare IS NULL THEN NULL
                ELSE C.ActualTare - C.TheoreticalTare
            END AS TareDiffKg,
            CASE
                WHEN C.ObdNetWeightTotal > 20000 THEN 40.0
                WHEN C.ObdNetWeightTotal > 10000 THEN 30.0
                WHEN C.ObdNetWeightTotal > 0 THEN 20.0
                ELSE NULL
            END AS AllowedDiffKg
        FROM Calc AS C
    ),
    Statused AS (
        SELECT
            D.*,
            CASE
                WHEN D.GoodsType = 1 AND D.NetWeightRepeat IS NOT NULL AND D.NetWeightTruck IS NOT NULL THEN
                    CASE WHEN ABS(D.NetWeightRepeat - D.NetWeightTruck) <= 30 THEN N'OK' ELSE N'PM REVIEWED' END
                WHEN D.TareDiffKg IS NULL OR D.AllowedDiffKg IS NULL THEN NULL
                WHEN D.TareDiffKg <= -23 THEN N'Thiếu hàng'
                WHEN D.TareDiffKg > D.AllowedDiffKg * 1.10 THEN N'PM REVIEWED'
                ELSE N'OK'
            END AS WeightApproveStatus
        FROM Diff AS D
    )
    SELECT TOP (@Top)
        S.Id,
        S.VehicleNumber,
        S.RecordNumber,
        S.LoadingOrder,
        S.CustomerName,
        CASE
            WHEN S.WeightApproveStatus IN (N'Thiếu hàng', N'PM REVIEWED') THEN S.WeightApproveStatus
            WHEN S.CheckLoadWeight < 0 THEN N'OVER_INSPECTION_LOAD'
            ELSE S.WeightApproveStatus
        END AS ExceptionKind,
        S.WeightApproveStatus,
        S.CheckLoadWeight,
        S.VehicleWeightMax,
        S.ObdNetWeightTotal,
        S.GoodsType,
        S.TareDiffKg,
        S.NetWeightRepeat,
        S.NetWeightTruck,
        S.VehicleWeightOut,
        S.ObdTotalWeightSum
    FROM Statused AS S
    WHERE S.WeightApproveStatus IN (N'Thiếu hàng', N'PM REVIEWED')
       OR S.CheckLoadWeight < 0
    ORDER BY S.Id DESC;
END
GO
