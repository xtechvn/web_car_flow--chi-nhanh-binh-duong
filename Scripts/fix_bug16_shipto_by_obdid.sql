-- Bug 16: Ship-to Party lấy đúng theo OBD gắn (ObdConfig.ObdId), không lấy đăng ký KH.
CREATE OR ALTER PROCEDURE dbo.SP_GetVehicleInspectionObdByVehicleIds
    @Ids NVARCHAR(MAX)
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @LoadingDate DATE = dbo.fn_GetObdBusinessDate(GETDATE());
    DECLARE @Version INT = (SELECT MAX([Version]) FROM dbo.ObdConfig WHERE LoadingDate = @LoadingDate);

    ;WITH Ids AS (
        SELECT TRY_CAST(LTRIM(RTRIM(value)) AS INT) AS VehicleInspectionId
        FROM STRING_SPLIT(@Ids, ',')
        WHERE LTRIM(RTRIM(value)) <> ''
    ),
    WeightByDelivery AS (
        SELECT o.Delivery,
               SUM(o.NetWeight) AS NetWeight,
               SUM(o.TotalWeight) AS TotalWeight,
               MAX(o.LoadingDate) AS LoadingDate,
               MAX(o.[Version]) AS [Version]
        FROM dbo.ObdConfig o
        WHERE @Version IS NOT NULL
          AND o.LoadingDate = @LoadingDate
          AND o.[Version] = @Version
        GROUP BY o.Delivery
    ),
    PoByDelivery AS (
        SELECT Delivery, PurchasingDocument
        FROM (
            SELECT Delivery,
                   LTRIM(RTRIM(PurchasingDocument)) AS PurchasingDocument,
                   ROW_NUMBER() OVER (
                       PARTITION BY Delivery
                       ORDER BY CASE WHEN LoadingDate = @LoadingDate AND [Version] = @Version THEN 0 ELSE 1 END,
                                LoadingDate DESC, [Version] DESC, ObdId DESC
                   ) AS rn
            FROM dbo.ObdConfig
            WHERE PurchasingDocument IS NOT NULL
              AND LTRIM(RTRIM(PurchasingDocument)) <> ''
        ) p
        WHERE rn = 1
    )
    SELECT MIN(v.Id) AS Id,
           v.VehicleInspectionId,
           MAX(v.ObdId) AS ObdId,
           v.Delivery,
           MAX(v.UserCreateID) AS UserCreateID,
           MIN(v.CreateDate) AS CreateDate,
           w.LoadingDate,
           w.[Version],
           ISNULL(w.NetWeight, 0) AS NetWeight,
           w.TotalWeight,
           po.PurchasingDocument,
           -- Ship-to theo đúng bản ghi OBD gắn (ObdId); fallback Delivery nếu thiếu
           COALESCE(
               MAX(NULLIF(LTRIM(RTRIM(oc.ShipToParty)), '')),
               MAX(NULLIF(LTRIM(RTRIM(oc2.ShipToParty)), ''))
           ) AS ShipToParty,
           COALESCE(
               MAX(NULLIF(LTRIM(RTRIM(oc.ShipToPartyName)), '')),
               MAX(NULLIF(LTRIM(RTRIM(oc2.ShipToPartyName)), ''))
           ) AS ShipToPartyName
    FROM dbo.VehicleInspectionObd v
    INNER JOIN Ids i ON i.VehicleInspectionId = v.VehicleInspectionId
    LEFT JOIN WeightByDelivery w ON w.Delivery = v.Delivery
    LEFT JOIN PoByDelivery po ON po.Delivery = v.Delivery
    LEFT JOIN dbo.ObdConfig oc ON oc.ObdId = v.ObdId
    OUTER APPLY (
        SELECT TOP 1 o.ShipToParty, o.ShipToPartyName
        FROM dbo.ObdConfig o
        WHERE o.Delivery = v.Delivery
          AND (
                (o.ShipToPartyName IS NOT NULL AND LTRIM(RTRIM(o.ShipToPartyName)) <> '')
             OR (o.ShipToParty IS NOT NULL AND LTRIM(RTRIM(o.ShipToParty)) <> '')
          )
        ORDER BY CASE WHEN o.LoadingDate = @LoadingDate AND o.[Version] = @Version THEN 0 ELSE 1 END,
                 o.LoadingDate DESC, o.[Version] DESC, o.ObdId DESC
    ) oc2
    GROUP BY v.VehicleInspectionId, v.Delivery, w.LoadingDate, w.[Version], w.NetWeight, w.TotalWeight,
             po.PurchasingDocument
    ORDER BY v.VehicleInspectionId, MIN(v.CreateDate), v.Delivery;
END
GO

PRINT N'fix_bug16_shipto_by_obdid applied';
GO
