-- =============================================================================
-- 12 — SP_Chatbot_VehicleWeights + SP_Chatbot_VehicleObdNetBatch
-- Correct OBD net: for each Delivery linked to the trip, use that Delivery's
-- LoadingDate (from linked ObdConfig row), take latest Version on that date,
-- SUM ALL ObdConfig lines for Delivery+LoadingDate+Version.
-- Does NOT modify SP_GetVehicleInspectionObdByVehicleIds or other CMS objects.
-- Also re-ALTER SP_Chatbot_WeighingExceptions to use the same OBD net logic.
-- =============================================================================

SET NOCOUNT ON;
GO

-- ---------------------------------------------------------------------------
-- Batch: VehicleInspectionId → NetWeightKg / ObdTotalKg (for list / by-plate)
-- ---------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_VehicleObdNetBatch
    @Ids NVARCHAR(MAX)
AS
BEGIN
    SET NOCOUNT ON;

    ;WITH Ids AS (
        SELECT DISTINCT TRY_CAST(LTRIM(RTRIM(value)) AS INT) AS VehicleInspectionId
        FROM STRING_SPLIT(@Ids, ',')
        WHERE LTRIM(RTRIM(value)) <> ''
          AND TRY_CAST(LTRIM(RTRIM(value)) AS INT) IS NOT NULL
    ),
    Linked AS (
        SELECT
            v.VehicleInspectionId,
            v.Delivery,
            oc.LoadingDate AS LinkLoadingDate
        FROM dbo.VehicleInspectionObd AS v WITH (NOLOCK)
        INNER JOIN Ids AS i ON i.VehicleInspectionId = v.VehicleInspectionId
        LEFT JOIN dbo.ObdConfig AS oc WITH (NOLOCK) ON oc.ObdId = v.ObdId
    ),
    DeliveryDate AS (
        SELECT
            L.VehicleInspectionId,
            L.Delivery,
            COALESCE(
                MAX(L.LinkLoadingDate),
                (
                    SELECT TOP (1) o.LoadingDate
                    FROM dbo.ObdConfig AS o WITH (NOLOCK)
                    WHERE o.Delivery = L.Delivery
                      AND ISNULL(o.NetWeight, 0) <> 0
                    ORDER BY o.LoadingDate DESC, o.[Version] DESC
                )
            ) AS LoadingDate
        FROM Linked AS L
        GROUP BY L.VehicleInspectionId, L.Delivery
    ),
    DeliveryVer AS (
        SELECT
            d.VehicleInspectionId,
            d.Delivery,
            d.LoadingDate,
            (
                SELECT MAX(o.[Version])
                FROM dbo.ObdConfig AS o WITH (NOLOCK)
                WHERE o.Delivery = d.Delivery
                  AND o.LoadingDate = d.LoadingDate
            ) AS [Version]
        FROM DeliveryDate AS d
        WHERE d.LoadingDate IS NOT NULL
    ),
    DeliveryAgg AS (
        SELECT
            dv.VehicleInspectionId,
            dv.Delivery,
            SUM(ISNULL(o.NetWeight, 0)) AS NetKg,
            SUM(o.TotalWeight) AS TotalKg
        FROM DeliveryVer AS dv
        INNER JOIN dbo.ObdConfig AS o WITH (NOLOCK)
            ON o.Delivery = dv.Delivery
           AND o.LoadingDate = dv.LoadingDate
           AND o.[Version] = dv.[Version]
        WHERE dv.[Version] IS NOT NULL
        GROUP BY dv.VehicleInspectionId, dv.Delivery
    )
    SELECT
        i.VehicleInspectionId,
        CAST(ISNULL(SUM(a.NetKg), 0) AS DECIMAL(18, 3)) AS NetWeightKg,
        CAST(SUM(a.TotalKg) AS DECIMAL(18, 3)) AS ObdTotalKg
    FROM Ids AS i
    LEFT JOIN DeliveryAgg AS a ON a.VehicleInspectionId = i.VehicleInspectionId
    GROUP BY i.VehicleInspectionId
    ORDER BY i.VehicleInspectionId;
END
GO

-- ---------------------------------------------------------------------------
-- Full weights for one trip: header / deliveries / troughs / multi-weight
-- ---------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_VehicleWeights
    @VehicleInspectionId INT
AS
BEGIN
    SET NOCOUNT ON;

    IF (@VehicleInspectionId IS NULL OR @VehicleInspectionId <= 0)
        RETURN;

    ;WITH Linked AS (
        SELECT
            v.VehicleInspectionId,
            v.Delivery,
            oc.LoadingDate AS LinkLoadingDate,
            oc.ShipToParty AS LinkShipTo,
            oc.ShipToPartyName AS LinkShipToName
        FROM dbo.VehicleInspectionObd AS v WITH (NOLOCK)
        LEFT JOIN dbo.ObdConfig AS oc WITH (NOLOCK) ON oc.ObdId = v.ObdId
        WHERE v.VehicleInspectionId = @VehicleInspectionId
    ),
    DeliveryDate AS (
        SELECT
            L.Delivery,
            COALESCE(
                MAX(L.LinkLoadingDate),
                (
                    SELECT TOP (1) o.LoadingDate
                    FROM dbo.ObdConfig AS o WITH (NOLOCK)
                    WHERE o.Delivery = L.Delivery
                      AND ISNULL(o.NetWeight, 0) <> 0
                    ORDER BY o.LoadingDate DESC, o.[Version] DESC
                )
            ) AS LoadingDate,
            MAX(NULLIF(LTRIM(RTRIM(L.LinkShipTo)), N'')) AS LinkShipTo,
            MAX(NULLIF(LTRIM(RTRIM(L.LinkShipToName)), N'')) AS LinkShipToName
        FROM Linked AS L
        GROUP BY L.Delivery
    ),
    DeliveryVer AS (
        SELECT
            d.Delivery,
            d.LoadingDate,
            d.LinkShipTo,
            d.LinkShipToName,
            (
                SELECT MAX(o.[Version])
                FROM dbo.ObdConfig AS o WITH (NOLOCK)
                WHERE o.Delivery = d.Delivery
                  AND o.LoadingDate = d.LoadingDate
            ) AS [Version]
        FROM DeliveryDate AS d
        WHERE d.LoadingDate IS NOT NULL
    ),
    DeliveryAgg AS (
        SELECT
            dv.Delivery,
            dv.LoadingDate,
            dv.[Version],
            COUNT(*) AS LineCount,
            CAST(SUM(ISNULL(o.NetWeight, 0)) AS DECIMAL(18, 3)) AS NetKg,
            CAST(SUM(o.TotalWeight) AS DECIMAL(18, 3)) AS TotalKg,
            COALESCE(
                MAX(NULLIF(LTRIM(RTRIM(o.ShipToParty)), N'')),
                dv.LinkShipTo
            ) AS ShipToParty,
            COALESCE(
                MAX(NULLIF(LTRIM(RTRIM(o.ShipToPartyName)), N'')),
                dv.LinkShipToName
            ) AS ShipToPartyName
        FROM DeliveryVer AS dv
        INNER JOIN dbo.ObdConfig AS o WITH (NOLOCK)
            ON o.Delivery = dv.Delivery
           AND o.LoadingDate = dv.LoadingDate
           AND o.[Version] = dv.[Version]
        WHERE dv.[Version] IS NOT NULL
        GROUP BY dv.Delivery, dv.LoadingDate, dv.[Version], dv.LinkShipTo, dv.LinkShipToName
    ),
    ObdSum AS (
        SELECT
            CAST(ISNULL(SUM(NetKg), 0) AS DECIMAL(18, 3)) AS NetWeightKg,
            CAST(SUM(TotalKg) AS DECIMAL(18, 3)) AS ObdTotalKg
        FROM DeliveryAgg
    ),
    MultiSum AS (
        SELECT
            CAST(ISNULL(SUM(CASE WHEN WeightKind = 1 THEN NetWeightKg END), 0) AS DECIMAL(18, 3)) AS WeighOutMultiKg,
            CAST(ISNULL(SUM(CASE WHEN WeightKind = 2 THEN NetWeightKg END), 0) AS DECIMAL(18, 3)) AS NetRepeatMultiKg,
            CAST(ISNULL(SUM(CASE WHEN WeightKind = 3 THEN NetWeightKg END), 0) AS DECIMAL(18, 3)) AS NetTruckMultiKg
        FROM dbo.VehicleMultiWeight WITH (NOLOCK)
        WHERE VehicleInspectionId = @VehicleInspectionId
    ),
    TroughSum AS (
        SELECT CAST(ISNULL(SUM(VehicleTroughWeight), 0) AS DECIMAL(18, 3)) AS TroughWeightKg
        FROM dbo.TroughWeight WITH (NOLOCK)
        WHERE VehicleInspectionId = @VehicleInspectionId
    ),
    Insp AS (
        SELECT TOP (1)
            I.VehicleWeightMax,
            I.ExpirationDate
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        INNER JOIN dbo.Inspection AS I WITH (NOLOCK)
            ON dbo.fn_Chatbot_NormalizePlate(I.VehicleNumber) = dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber)
        WHERE V.Id = @VehicleInspectionId
        ORDER BY I.ExpirationDate DESC, I.Id DESC
    )
    -- Result set 1: header (kg)
    SELECT
        V.Id AS VehicleInspectionId,
        V.VehicleNumber,
        CAST(ISNULL(V.VehicleWeightIn, 0) AS DECIMAL(18, 3)) AS WeighInKg,
        CAST(
            CASE
                WHEN MS.WeighOutMultiKg > 0 THEN MS.WeighOutMultiKg
                ELSE ISNULL(V.VehicleWeightOut, 0)
            END AS DECIMAL(18, 3)
        ) AS WeighOutKg,
        CAST(
            CASE
                WHEN TS.TroughWeightKg > 0 THEN TS.TroughWeightKg
                ELSE ISNULL(V.VehicleTroughWeight, 0)
            END AS DECIMAL(18, 3)
        ) AS TroughWeightKg,
        CAST(
            CASE
                WHEN MS.NetRepeatMultiKg > 0 THEN MS.NetRepeatMultiKg
                ELSE ISNULL(V.NetWeightRepeat, 0)
            END AS DECIMAL(18, 3)
        ) AS NetRepeatKg,
        CAST(
            CASE
                WHEN MS.NetTruckMultiKg > 0 THEN MS.NetTruckMultiKg
                ELSE ISNULL(V.NetWeightTruck, 0)
            END AS DECIMAL(18, 3)
        ) AS NetTruckKg,
        OS.NetWeightKg,
        OS.ObdTotalKg,
        CAST(CASE WHEN OS.ObdTotalKg IS NULL THEN NULL ELSE OS.ObdTotalKg - OS.NetWeightKg END AS DECIMAL(18, 3)) AS TheoreticalTareKg,
        CAST(
            CASE
                WHEN (
                    CASE WHEN MS.WeighOutMultiKg > 0 THEN MS.WeighOutMultiKg ELSE V.VehicleWeightOut END
                ) IS NULL THEN NULL
                ELSE (
                    CASE WHEN MS.WeighOutMultiKg > 0 THEN MS.WeighOutMultiKg ELSE V.VehicleWeightOut END
                ) - OS.NetWeightKg
            END AS DECIMAL(18, 3)
        ) AS ActualTareKg,
        CAST(
            CASE
                WHEN OS.ObdTotalKg IS NULL THEN NULL
                WHEN (
                    CASE WHEN MS.WeighOutMultiKg > 0 THEN MS.WeighOutMultiKg ELSE V.VehicleWeightOut END
                ) IS NULL THEN NULL
                ELSE (
                    (
                        CASE WHEN MS.WeighOutMultiKg > 0 THEN MS.WeighOutMultiKg ELSE V.VehicleWeightOut END
                    ) - OS.NetWeightKg
                ) - (OS.ObdTotalKg - OS.NetWeightKg)
            END AS DECIMAL(18, 3)
        ) AS TareDiffKg,
        CAST(
            CASE
                WHEN OS.NetWeightKg > 20000 THEN 40
                WHEN OS.NetWeightKg > 10000 THEN 30
                WHEN OS.NetWeightKg > 0 THEN 20
                ELSE NULL
            END AS DECIMAL(18, 3)
        ) AS AllowedDiffKg,
        CAST(ISNULL(INSP.VehicleWeightMax, 0) AS DECIMAL(18, 3)) AS InspectionMaxLoadKg,
        CAST(ISNULL(INSP.VehicleWeightMax, 0) - OS.NetWeightKg AS DECIMAL(18, 3)) AS CheckLoadKg,
        CASE
            WHEN V.GoodsType = 1
                 AND COALESCE(NULLIF(MS.NetRepeatMultiKg, 0), V.NetWeightRepeat) IS NOT NULL
                 AND COALESCE(NULLIF(MS.NetTruckMultiKg, 0), V.NetWeightTruck) IS NOT NULL
                THEN CASE
                    WHEN ABS(
                        COALESCE(NULLIF(MS.NetRepeatMultiKg, 0), V.NetWeightRepeat)
                        - COALESCE(NULLIF(MS.NetTruckMultiKg, 0), V.NetWeightTruck)
                    ) <= 30 THEN N'OK'
                    ELSE N'PM REVIEWED'
                END
            WHEN OS.ObdTotalKg IS NULL
              OR (
                    CASE WHEN MS.WeighOutMultiKg > 0 THEN MS.WeighOutMultiKg ELSE V.VehicleWeightOut END
                 ) IS NULL
                THEN NULL
            WHEN (
                (
                    CASE WHEN MS.WeighOutMultiKg > 0 THEN MS.WeighOutMultiKg ELSE V.VehicleWeightOut END
                ) - OS.NetWeightKg
            ) - (OS.ObdTotalKg - OS.NetWeightKg) <= -23 THEN N'Thiếu hàng'
            WHEN OS.NetWeightKg <= 0 THEN NULL
            WHEN (
                (
                    CASE WHEN MS.WeighOutMultiKg > 0 THEN MS.WeighOutMultiKg ELSE V.VehicleWeightOut END
                ) - OS.NetWeightKg
            ) - (OS.ObdTotalKg - OS.NetWeightKg)
                > (
                    CASE
                        WHEN OS.NetWeightKg > 20000 THEN 40.0
                        WHEN OS.NetWeightKg > 10000 THEN 30.0
                        ELSE 20.0
                    END
                ) * 1.10
                THEN N'PM REVIEWED'
            ELSE N'OK'
        END AS WeightApproveStatus
    FROM dbo.VehicleInspection AS V WITH (NOLOCK)
    CROSS JOIN ObdSum AS OS
    CROSS JOIN MultiSum AS MS
    CROSS JOIN TroughSum AS TS
    LEFT JOIN Insp AS INSP ON 1 = 1
    WHERE V.Id = @VehicleInspectionId;

    -- Result set 2: deliveries
    ;WITH Linked AS (
        SELECT v.Delivery, oc.LoadingDate AS LinkLoadingDate,
               oc.ShipToParty AS LinkShipTo, oc.ShipToPartyName AS LinkShipToName
        FROM dbo.VehicleInspectionObd AS v WITH (NOLOCK)
        LEFT JOIN dbo.ObdConfig AS oc WITH (NOLOCK) ON oc.ObdId = v.ObdId
        WHERE v.VehicleInspectionId = @VehicleInspectionId
    ),
    DeliveryDate AS (
        SELECT
            L.Delivery,
            COALESCE(
                MAX(L.LinkLoadingDate),
                (
                    SELECT TOP (1) o.LoadingDate
                    FROM dbo.ObdConfig AS o WITH (NOLOCK)
                    WHERE o.Delivery = L.Delivery AND ISNULL(o.NetWeight, 0) <> 0
                    ORDER BY o.LoadingDate DESC, o.[Version] DESC
                )
            ) AS LoadingDate,
            MAX(NULLIF(LTRIM(RTRIM(L.LinkShipTo)), N'')) AS LinkShipTo,
            MAX(NULLIF(LTRIM(RTRIM(L.LinkShipToName)), N'')) AS LinkShipToName
        FROM Linked AS L
        GROUP BY L.Delivery
    ),
    DeliveryVer AS (
        SELECT
            d.*,
            (
                SELECT MAX(o.[Version])
                FROM dbo.ObdConfig AS o WITH (NOLOCK)
                WHERE o.Delivery = d.Delivery AND o.LoadingDate = d.LoadingDate
            ) AS [Version]
        FROM DeliveryDate AS d
        WHERE d.LoadingDate IS NOT NULL
    )
    SELECT
        dv.Delivery,
        dv.LoadingDate,
        dv.[Version],
        COUNT(*) AS LineCount,
        CAST(SUM(ISNULL(o.NetWeight, 0)) AS DECIMAL(18, 3)) AS NetKg,
        CAST(SUM(o.TotalWeight) AS DECIMAL(18, 3)) AS TotalKg,
        COALESCE(MAX(NULLIF(LTRIM(RTRIM(o.ShipToParty)), N'')), dv.LinkShipTo) AS ShipToParty,
        COALESCE(MAX(NULLIF(LTRIM(RTRIM(o.ShipToPartyName)), N'')), dv.LinkShipToName) AS ShipToPartyName
    FROM DeliveryVer AS dv
    INNER JOIN dbo.ObdConfig AS o WITH (NOLOCK)
        ON o.Delivery = dv.Delivery
       AND o.LoadingDate = dv.LoadingDate
       AND o.[Version] = dv.[Version]
    WHERE dv.[Version] IS NOT NULL
    GROUP BY dv.Delivery, dv.LoadingDate, dv.[Version], dv.LinkShipTo, dv.LinkShipToName
    ORDER BY dv.Delivery;

    -- Result set 3: troughs
    SELECT
        T.Id,
        T.TroughType,
        CAST(T.VehicleTroughWeight AS DECIMAL(18, 3)) AS WeightKg,
        T.CreatedDate,
        T.StartDate,
        T.EndDate
    FROM dbo.TroughWeight AS T WITH (NOLOCK)
    WHERE T.VehicleInspectionId = @VehicleInspectionId
    ORDER BY T.Id;

    -- Result set 4: VehicleMultiWeight (1=out, 2=repeat, 3=truck)
    SELECT
        M.Id,
        M.WeightKind,
        M.SkuLine AS [LineNo],
        CAST(M.NetWeightKg AS DECIMAL(18, 3)) AS NetWeightKg,
        M.CreatedDate,
        M.UpdatedDate
    FROM dbo.VehicleMultiWeight AS M WITH (NOLOCK)
    WHERE M.VehicleInspectionId = @VehicleInspectionId
    ORDER BY M.WeightKind, M.SkuLine, M.Id;
END
GO

-- Fix weighing-exceptions OBD net (same Delivery+date+version logic)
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
            ISNULL(I.VehicleWeightMax, 0) AS VehicleWeightMax
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        OUTER APPLY (
            SELECT TOP (1) I.VehicleWeightMax
            FROM dbo.Inspection AS I WITH (NOLOCK)
            WHERE dbo.fn_Chatbot_NormalizePlate(I.VehicleNumber) = dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber)
            ORDER BY I.ExpirationDate DESC, I.Id DESC
        ) AS I
        WHERE V.RegisterDateOnline >= @PrevFloor
          AND V.RegisterDateOnline <= DATEADD(DAY, 1, @Cutoff)
          AND V.VehicleWeighingStatus = 0
    ),
    Linked AS (
        SELECT v.VehicleInspectionId, v.Delivery, oc.LoadingDate AS LinkLoadingDate
        FROM dbo.VehicleInspectionObd AS v WITH (NOLOCK)
        INNER JOIN Base AS b ON b.Id = v.VehicleInspectionId
        LEFT JOIN dbo.ObdConfig AS oc WITH (NOLOCK) ON oc.ObdId = v.ObdId
    ),
    DeliveryDate AS (
        SELECT
            L.VehicleInspectionId,
            L.Delivery,
            COALESCE(
                MAX(L.LinkLoadingDate),
                (
                    SELECT TOP (1) o.LoadingDate
                    FROM dbo.ObdConfig AS o WITH (NOLOCK)
                    WHERE o.Delivery = L.Delivery AND ISNULL(o.NetWeight, 0) <> 0
                    ORDER BY o.LoadingDate DESC, o.[Version] DESC
                )
            ) AS LoadingDate
        FROM Linked AS L
        GROUP BY L.VehicleInspectionId, L.Delivery
    ),
    DeliveryVer AS (
        SELECT
            d.VehicleInspectionId,
            d.Delivery,
            d.LoadingDate,
            (
                SELECT MAX(o.[Version])
                FROM dbo.ObdConfig AS o WITH (NOLOCK)
                WHERE o.Delivery = d.Delivery AND o.LoadingDate = d.LoadingDate
            ) AS [Version]
        FROM DeliveryDate AS d
        WHERE d.LoadingDate IS NOT NULL
    ),
    ObdAgg AS (
        SELECT
            dv.VehicleInspectionId,
            CAST(SUM(ISNULL(o.NetWeight, 0)) AS DECIMAL(18, 3)) AS ObdNetWeightTotal,
            CAST(SUM(o.TotalWeight) AS DECIMAL(18, 3)) AS ObdTotalWeightSum
        FROM DeliveryVer AS dv
        INNER JOIN dbo.ObdConfig AS o WITH (NOLOCK)
            ON o.Delivery = dv.Delivery
           AND o.LoadingDate = dv.LoadingDate
           AND o.[Version] = dv.[Version]
        WHERE dv.[Version] IS NOT NULL
        GROUP BY dv.VehicleInspectionId
    ),
    Calc AS (
        SELECT
            B.*,
            ISNULL(OA.ObdNetWeightTotal, 0) AS ObdNetWeightTotal,
            OA.ObdTotalWeightSum,
            (B.VehicleWeightMax - ISNULL(OA.ObdNetWeightTotal, 0)) AS CheckLoadWeight,
            CASE WHEN OA.ObdTotalWeightSum IS NULL THEN NULL
                 ELSE OA.ObdTotalWeightSum - ISNULL(OA.ObdNetWeightTotal, 0) END AS TheoreticalTare,
            CASE WHEN B.VehicleWeightOut IS NULL THEN NULL
                 ELSE B.VehicleWeightOut - ISNULL(OA.ObdNetWeightTotal, 0) END AS ActualTare
        FROM Base AS B
        LEFT JOIN ObdAgg AS OA ON OA.VehicleInspectionId = B.Id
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
    )
    SELECT TOP (@Top)
        D.Id,
        D.VehicleNumber,
        D.RecordNumber,
        D.LoadingOrder,
        D.CustomerName,
        CASE
            WHEN D.GoodsType = 1 AND D.NetWeightRepeat IS NOT NULL AND D.NetWeightTruck IS NOT NULL
                THEN CASE WHEN ABS(D.NetWeightRepeat - D.NetWeightTruck) <= 30 THEN N'OK' ELSE N'PM REVIEWED' END
            WHEN D.TareDiffKg IS NULL THEN NULL
            WHEN D.TareDiffKg <= -23 THEN N'Thiếu hàng'
            WHEN D.AllowedDiffKg IS NULL THEN NULL
            WHEN D.TareDiffKg > D.AllowedDiffKg * 1.10 THEN N'PM REVIEWED'
            ELSE N'OK'
        END AS WeightApproveStatus,
        CASE
            WHEN D.GoodsType = 1 AND D.NetWeightRepeat IS NOT NULL AND D.NetWeightTruck IS NOT NULL
                AND ABS(D.NetWeightRepeat - D.NetWeightTruck) > 30 THEN N'bulk_pm_reviewed'
            WHEN D.TareDiffKg <= -23 THEN N'thieu_hang'
            WHEN D.AllowedDiffKg IS NOT NULL AND D.TareDiffKg > D.AllowedDiffKg * 1.10 THEN N'pm_reviewed'
            WHEN D.CheckLoadWeight < 0 THEN N'over_inspection_max'
            ELSE N'other'
        END AS ExceptionKind,
        D.CheckLoadWeight,
        D.VehicleWeightMax,
        D.ObdNetWeightTotal,
        D.GoodsType,
        D.TareDiffKg,
        D.NetWeightRepeat,
        D.NetWeightTruck,
        D.VehicleWeightOut,
        D.ObdTotalWeightSum
    FROM Diff AS D
    WHERE
        (D.GoodsType = 1 AND D.NetWeightRepeat IS NOT NULL AND D.NetWeightTruck IS NOT NULL
            AND ABS(D.NetWeightRepeat - D.NetWeightTruck) > 30)
        OR (D.TareDiffKg IS NOT NULL AND D.TareDiffKg <= -23)
        OR (D.AllowedDiffKg IS NOT NULL AND D.TareDiffKg IS NOT NULL AND D.TareDiffKg > D.AllowedDiffKg * 1.10)
        OR (D.CheckLoadWeight < 0)
    ORDER BY D.Id DESC;
END
GO

GRANT EXECUTE ON dbo.SP_Chatbot_VehicleWeights TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_VehicleObdNetBatch TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_WeighingExceptions TO chatbot_reader;
GO

PRINT N'12_sp_chatbot_vehicle_weights applied.';
GO
