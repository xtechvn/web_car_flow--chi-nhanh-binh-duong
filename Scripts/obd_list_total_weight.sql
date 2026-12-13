-- Bổ sung TotalWeight vào SP lấy OBD đã gắn xe (ListVehicles tịnh bì lý thuyết).
-- Chạy lại được.
IF OBJECT_ID(N'dbo.SP_GetVehicleInspectionObdByVehicleIds', N'P') IS NOT NULL
    DROP PROCEDURE dbo.SP_GetVehicleInspectionObdByVehicleIds;
GO
CREATE PROCEDURE dbo.SP_GetVehicleInspectionObdByVehicleIds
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
    ),
    ShipToByDelivery AS (
        SELECT Delivery, ShipToParty, ShipToPartyName
        FROM (
            SELECT Delivery,
                   LTRIM(RTRIM(ShipToParty)) AS ShipToParty,
                   LTRIM(RTRIM(ShipToPartyName)) AS ShipToPartyName,
                   ROW_NUMBER() OVER (
                       PARTITION BY Delivery
                       ORDER BY CASE WHEN LoadingDate = @LoadingDate AND [Version] = @Version THEN 0 ELSE 1 END,
                                LoadingDate DESC, [Version] DESC, ObdId DESC
                   ) AS rn
            FROM dbo.ObdConfig
            WHERE (ShipToParty IS NOT NULL AND LTRIM(RTRIM(ShipToParty)) <> '')
               OR (ShipToPartyName IS NOT NULL AND LTRIM(RTRIM(ShipToPartyName)) <> '')
        ) s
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
           st.ShipToParty,
           st.ShipToPartyName
    FROM dbo.VehicleInspectionObd v
    INNER JOIN Ids i ON i.VehicleInspectionId = v.VehicleInspectionId
    LEFT JOIN WeightByDelivery w ON w.Delivery = v.Delivery
    LEFT JOIN PoByDelivery po ON po.Delivery = v.Delivery
    LEFT JOIN ShipToByDelivery st ON st.Delivery = v.Delivery
    GROUP BY v.VehicleInspectionId, v.Delivery, w.LoadingDate, w.[Version], w.NetWeight, w.TotalWeight,
             po.PurchasingDocument, st.ShipToParty, st.ShipToPartyName
    ORDER BY v.VehicleInspectionId, MIN(v.CreateDate), v.Delivery;
END
GO
