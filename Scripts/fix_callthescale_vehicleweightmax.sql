-- B3 CallTheScale: trả đúng cột VehicleWeightMax (K đăng kiểm) theo biển số — giống B2 ProcessingIsLoading.
-- Bug: SP cũ alias thành VehicleLoad nên UI cột Tải trọng xe trống.
CREATE OR ALTER PROCEDURE [dbo].[SP_GetListVehicleCallTheScale]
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
	SET NOCOUNT ON;

	DECLARE @PrevDateTime datetime =
	(
		SELECT TOP 1 RegisterDateOnline
		FROM VehicleInspection
		WHERE RegisterDateOnline > DATEADD(MINUTE, -5, DATEADD(DAY, -1, @RegisterDateOnline))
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
		RecordNumber, LoadingOrder,
		CustomerName,
		V.VehicleNumber,
		RegisterDateOnline,
		DriverName,
		LicenseNumber,
		PhoneNumber,
		TroughType,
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
		ProcessingIsLoadingDate,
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
	AND ( @LoadType IS NULL
    OR (@LoadType = 0 AND V.LoadType IN (
            SELECT CAST(value AS INT)
            FROM STRING_SPLIT('0,2', ',')
        ))
    OR (@LoadType <> 0 AND V.LoadType = @LoadType))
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
		 OR (
				V.VehicleStatus = 0
			AND CAST(V.RegisterDateOnline AS DATE) >= CAST(GETDATE() AS DATE)
			)
	    )
	ORDER BY V.ProcessingIsLoadingDate ASC;
END
GO

PRINT N'SP_GetListVehicleCallTheScale: VehicleWeightMax fixed';
GO
