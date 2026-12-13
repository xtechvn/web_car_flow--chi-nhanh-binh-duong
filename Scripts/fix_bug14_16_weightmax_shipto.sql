-- =============================================================================
-- Bug 14 + 16 (Bình Dương):
--  - SP_GetListVehicleListVehicles: JOIN Inspection.VehicleWeightMax (K)
--  - SP_GetVehicleInspectionObdByVehicleIds: trả ShipToParty / ShipToPartyName
-- Giữ CheckerName, ForkliftName, DiffClassify đã có trên live.
-- =============================================================================

CREATE OR ALTER PROCEDURE [dbo].[SP_GetListVehicleListVehicles]
	@VehicleNumber varchar(50) = null,
	@PhoneNumber varchar(50) = null,
	@VehicleStatus int = null,
	@LoadType int = null,
	@VehicleWeighingType int = null,
	@VehicleTroughStatus varchar(50) = null,
	@TroughType int = null,
	@VehicleWeighingStatus int = null,
	@LoadingStatus int = null,
	@VehicleWeighedstatus int = null,
	@RegisterDateOnline datetime
AS
BEGIN
	DECLARE @PrevDateTime datetime =
	(
		SELECT TOP 1 RegisterDateOnline
		FROM VehicleInspection
		WHERE  RegisterDateOnline >  DATEADD(MINUTE, -5, DATEADD(DAY, -1, @RegisterDateOnline))
      AND RecordNumber = 1
		ORDER BY RecordNumber ASC
	);
	IF (@PrevDateTime IS NULL)
	BEGIN
		SET @PrevDateTime =
		(
			SELECT TOP 1 RegisterDateOnline
			FROM VehicleInspection
			WHERE CAST(RegisterDateOnline AS DATE) = CAST(@RegisterDateOnline AS DATE)
			ORDER BY RecordNumber ASC
		);
	END

	SELECT
		V.Id,
		RecordNumber,
		CustomerName,
		VehicleNumber,
		RegisterDateOnline,
		DriverName,
		LicenseNumber,
		PhoneNumber,
		VehicleLoad,
		VehicleStatus,
		LoadType,
		VehicleWeighingTimeComeIn,
		VehicleWeighingTimeComeOut,
		IssueCreateDate,
		IssueUpdatedDate,
		VehicleWeighingTimeComplete,
		VehicleTroughWeight,
		AudioPath,
		VehicleTroughStatus,
		LoadingType,
		ac6.Description AS VehicleWeighingStatusName,
		ac5.Description AS VehicleTroughStatusName,
		ac4.Description AS TroughTypeName,
		ac3.Description AS VehicleWeighingTypeName,
		ac2.Description AS VehicleStatusName,
		ac.Description AS LoadTypeName,
		ac7.Description AS LoadingStatusName,
		ac8.Description AS VehicleWeighedstatusName,
		VehicleTroughTimeComeOut,
		VehicleArrivalDate,
		TroughType,
		Note,
		CheckerName,
		ForkliftName,
		V.VehicleWeightIn,
		VehicleWeightOut,
		V.DiffClassify,
		ac9.Description AS DiffClassifyName,
		CAST(ISNULL(insp.VehicleWeightMax, 0) AS DECIMAL(18,2)) AS VehicleWeightMax
	FROM VehicleInspection V
	LEFT JOIN AllCode ac  ON V.LoadType = ac.CodeValue AND ac.Type = 'LOAD_TYPE'
	LEFT JOIN AllCode ac2 ON V.VehicleStatus = ac2.CodeValue AND ac2.Type = 'VEHICLE_STATUS'
	LEFT JOIN AllCode ac3 ON V.VehicleWeighingType = ac3.CodeValue AND ac3.Type = 'VEHICLEWEIGHING_TYPE'
	LEFT JOIN AllCode ac4 ON V.TroughType = ac4.CodeValue AND ac4.Type = 'TROUGH_TYPE'
	LEFT JOIN AllCode ac5 ON V.VehicleTroughStatus = ac5.CodeValue AND ac5.Type = 'VEHICLETROUGH_STATUS'
	LEFT JOIN AllCode ac6 ON V.VehicleWeighingStatus = ac6.CodeValue AND ac6.Type = 'VEHICLEWEIGHINGSTATUS'
	LEFT JOIN AllCode ac7 ON V.LoadingStatus = ac7.CodeValue AND ac7.Type = 'LOADINGSTATUS'
	LEFT JOIN AllCode ac8 ON V.VehicleWeighedstatus = ac8.CodeValue AND ac8.Type = 'VEHICLEWEIGHEDSTATUS'
	LEFT JOIN AllCode ac9 ON V.DiffClassify = ac9.CodeValue AND ac9.Type = 'DIFF_CLASSIFY'
	OUTER APPLY (
		SELECT TOP 1 I.VehicleWeightMax
		FROM Inspection I
		WHERE REPLACE(REPLACE(UPPER(ISNULL(I.VehicleNumber,'')), '-', ''), ' ', '')
		    = REPLACE(REPLACE(UPPER(ISNULL(V.VehicleNumber,'')), '-', ''), ' ', '')
		ORDER BY I.Id DESC
	) insp
	WHERE
	(
		 (@VehicleNumber IS NULL OR V.VehicleNumber LIKE N'%' + @VehicleNumber + '%')
	  OR (@PhoneNumber IS NULL OR V.PhoneNumber LIKE N'%' + @PhoneNumber + '%')
	)
	AND (@LoadType IS NULL OR V.LoadType = @LoadType)
	AND (@VehicleStatus IS NULL AND (V.VehicleStatus <> 0 OR V.VehicleStatus IS NULL) OR V.VehicleStatus = @VehicleStatus)
	AND (@VehicleWeighingType IS NULL AND (V.VehicleWeighingType <> 0 OR V.VehicleWeighingType IS NULL) OR V.VehicleWeighingType = @VehicleWeighingType)
	AND (@TroughType IS NULL OR V.TroughType = @TroughType)
	AND (
		 @VehicleTroughStatus IS NULL
		 AND ((V.VehicleTroughStatus <> 0 AND V.VehicleTroughStatus <> 4) OR V.VehicleTroughStatus IS NULL)
		 OR V.VehicleTroughStatus IN (SELECT CAST(value AS bigint) FROM STRING_SPLIT(@VehicleTroughStatus, ','))
		)
	AND (@VehicleWeighingStatus IS NULL AND (V.VehicleWeighingStatus <> 0 OR V.VehicleWeighingStatus IS NULL) OR V.VehicleWeighingStatus = @VehicleWeighingStatus)
	AND (@LoadingStatus IS NULL AND (V.LoadingStatus <> 0 OR V.LoadingStatus IS NULL) OR V.LoadingStatus = @LoadingStatus)
	AND (@VehicleWeighedstatus IS NULL AND (V.VehicleWeighedstatus <> 0 OR V.VehicleWeighedstatus IS NULL) OR V.VehicleWeighedstatus = @VehicleWeighedstatus)
	AND (
		 @RegisterDateOnline IS NULL
		 OR (V.RegisterDateOnline BETWEEN @PrevDateTime AND @RegisterDateOnline)
	    )
	ORDER BY V.VehicleTroughTimeComeOut  ASC
END
GO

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
    ),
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
           -- #16: Ship-to theo đúng ObdId gắn; fallback theo Delivery nếu thiếu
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

PRINT N'fix_bug14_16_weightmax_shipto applied';
GO
