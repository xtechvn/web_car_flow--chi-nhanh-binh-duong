-- B2 ProcessingIsLoading: trả GoodsType đã chọn ở B1 (CartoFactory)
SET NOCOUNT ON;

IF OBJECT_ID(N'dbo.SP_GetListVehicleProcessingIsLoading', N'P') IS NULL
BEGIN
    RAISERROR(N'SP_GetListVehicleProcessingIsLoading not found', 16, 1);
    RETURN;
END

DECLARE @def nvarchar(max) = OBJECT_DEFINITION(OBJECT_ID(N'dbo.SP_GetListVehicleProcessingIsLoading'));
IF CHARINDEX(N'V.GoodsType', @def) > 0 OR CHARINDEX(N'GoodsTypeName', @def) > 0
BEGIN
    PRINT N'Skip: GoodsType already in SP_GetListVehicleProcessingIsLoading';
    RETURN;
END
GO

CREATE OR ALTER PROCEDURE [dbo].[SP_GetListVehicleProcessingIsLoading]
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

	---------------------------------------------
	-- Lấy ngày giờ hôm trước theo RecordNumber nhỏ nhất
	---------------------------------------------
	DECLARE @PrevDateTime datetime =
	(
		SELECT TOP 1 RegisterDateOnline
		FROM VehicleInspection
		WHERE  RegisterDateOnline >  DATEADD(MINUTE, -5, DATEADD(DAY, -1, @RegisterDateOnline))
      AND RecordNumber = 1
		ORDER BY RecordNumber ASC
	)
		-- Nếu null → lấy ngày hôm nay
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
	---------------------------------------------
	-- MAIN QUERY
	---------------------------------------------
	SELECT 
		V.Id,
		RecordNumber, LoadingOrder,
		CustomerName,
		V.VehicleNumber,
		RegisterDateOnline,
		DriverName,
		LicenseNumber,
		PhoneNumber,
		ISNULL(I.VehicleWeightMax, 0)  VehicleWeightMax,
		V.GoodsType,
		ac11.Description AS GoodsTypeName,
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
		ac9.Description AS RankName,
		ac10.Description AS LoadingTypeName,
		V.ProtectNotes,
		I.Id InspectionId,
		VehicleArrivalDate,
		CSNotes, CSInternalNotes,
		 ISNULL(VehicleLoadTaken,0) VehicleLoadTaken,
		CASE 
 WHEN I.ExpirationDate IS NULL THEN 1                     -- Chưa có
    WHEN I.ExpirationDate < GETDATE() THEN 4                 -- Hết hạn
    WHEN DATEDIFF(DAY, GETDATE(), I.ExpirationDate) <= 7 THEN 3  -- Sắp hết hạn
    ELSE 2                                                    -- Còn hạn
END AS TrangThai

	FROM VehicleInspection V
	LEFT JOIN AllCode ac  ON V.LoadType = ac.CodeValue AND ac.Type = 'LOAD_TYPE'
	LEFT JOIN AllCode ac2 ON V.VehicleStatus = ac2.CodeValue AND ac2.Type = 'VEHICLE_STATUS'
	LEFT JOIN AllCode ac3 ON V.VehicleWeighingType = ac3.CodeValue AND ac3.Type = 'VEHICLEWEIGHING_TYPE'
	LEFT JOIN AllCode ac4 ON V.TroughType = ac4.CodeValue AND ac4.Type = 'TROUGH_TYPE'
	LEFT JOIN AllCode ac5 ON V.VehicleTroughStatus = ac5.CodeValue AND ac5.Type = 'VEHICLETROUGH_STATUS'
	LEFT JOIN AllCode ac6 ON V.VehicleWeighingStatus = ac6.CodeValue AND ac6.Type = 'VEHICLEWEIGHINGSTATUS'
	LEFT JOIN AllCode ac7 ON V.LoadingStatus = ac7.CodeValue AND ac7.Type = 'LOADINGSTATUS'
	LEFT JOIN AllCode ac8 ON V.VehicleWeighedstatus = ac8.CodeValue AND ac8.Type = 'VEHICLEWEIGHEDSTATUS'
	LEFT JOIN Inspection I 	ON UPPER(LTRIM(RTRIM(V.VehicleNumber))) = UPPER(LTRIM(RTRIM(I.VehicleNumber)))
	LEFT JOIN AllCode ac9 ON V.Rank = ac9.CodeValue AND ac9.Type = 'Rank_Type'
	LEFT JOIN AllCode ac10 ON V.LoadingType = ac10.CodeValue AND ac10.Type = 'Loading_Type'
	LEFT JOIN AllCode ac11 ON V.GoodsType = ac11.CodeValue AND ac11.Type = 'GOODS_TYPE'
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

	---------------------------------------------
	-- Điều kiện thời gian đã chỉnh sửa
	---------------------------------------------
	AND (
		 @RegisterDateOnline IS NULL
		      -- Case bình thường
     OR (V.RegisterDateOnline BETWEEN @PrevDateTime AND @RegisterDateOnline)

     -- Case đặc biệt: VehicleStatus = 0 và từ hôm nay trở đi
     OR (
            V.VehicleStatus = 0
        AND CAST(V.RegisterDateOnline AS DATE) >= CAST(GETDATE() AS DATE)
        )
	    )

	ORDER BY V.VehicleArrivalDate  ASC

END
GO

PRINT N'SP_GetListVehicleProcessingIsLoading recreated with GoodsType';
GO
