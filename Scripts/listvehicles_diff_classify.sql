-- =============================================================================
-- ListVehicles: Chênh lệch cho phép (tính UI) + Phân loại chênh lệch (dropdown lưu DB)
-- AllCode DIFF_CLASSIFY. Script chạy lại được.
-- =============================================================================

IF COL_LENGTH(N'dbo.VehicleInspection', N'DiffClassify') IS NULL
BEGIN
    ALTER TABLE dbo.VehicleInspection ADD DiffClassify INT NULL;
END
GO

-- Dùng NCHAR để sqlcmd không vỡ Unicode
IF NOT EXISTS (SELECT 1 FROM dbo.AllCode WHERE [Type] = N'DIFF_CLASSIFY')
BEGIN
    INSERT INTO dbo.AllCode ([Type], CodeValue, Description, OrderNo, CreateDate)
    VALUES
        (N'DIFF_CLASSIFY', 1, N'D' + NCHAR(0x01B0) + N' h' + NCHAR(0x00E0) + N'ng', 1, GETDATE()),
        (N'DIFF_CLASSIFY', 2, N'Xe ch' + NCHAR(0x1EA5) + N't d' + NCHAR(0x1ED3) + N'n ' + NCHAR(0x0111) + NCHAR(0x1EA7) + N'u', 2, GETDATE()),
        (N'DIFF_CLASSIFY', 3, N'Y' + NCHAR(0x1EBF) + N'u/D' + NCHAR(0x01B0) + N' b' + NCHAR(0x00EC), 3, GETDATE()),
        (N'DIFF_CLASSIFY', 4, N'D' + NCHAR(0x01B0) + N'/Thi' + NCHAR(0x1EBF) + N'u h' + NCHAR(0x00E0) + N'ng', 4, GETDATE()),
        (N'DIFF_CLASSIFY', 5, N'L' + NCHAR(0x00ED) + N' do kh' + NCHAR(0x00E1) + N'c', 5, GETDATE());
END
GO

-- Đồng bộ nhãn theo ảnh (kể cả khi AllCode đã có sẵn)
UPDATE dbo.AllCode SET Description = N'D' + NCHAR(0x01B0) + N' h' + NCHAR(0x00E0) + N'ng'
WHERE [Type] = N'DIFF_CLASSIFY' AND CodeValue = 1;
UPDATE dbo.AllCode SET Description = N'Xe ch' + NCHAR(0x1EA5) + N't d' + NCHAR(0x1ED3) + N'n ' + NCHAR(0x0111) + NCHAR(0x1EA7) + N'u'
WHERE [Type] = N'DIFF_CLASSIFY' AND CodeValue = 2;
UPDATE dbo.AllCode SET Description = N'Y' + NCHAR(0x1EBF) + N'u/D' + NCHAR(0x01B0) + N' b' + NCHAR(0x00EC)
WHERE [Type] = N'DIFF_CLASSIFY' AND CodeValue = 3;
UPDATE dbo.AllCode SET Description = N'D' + NCHAR(0x01B0) + N'/Thi' + NCHAR(0x1EBF) + N'u h' + NCHAR(0x00E0) + N'ng'
WHERE [Type] = N'DIFF_CLASSIFY' AND CodeValue = 4;
UPDATE dbo.AllCode SET Description = N'L' + NCHAR(0x00ED) + N' do kh' + NCHAR(0x00E1) + N'c'
WHERE [Type] = N'DIFF_CLASSIFY' AND CodeValue = 5;
GO

CREATE OR ALTER PROCEDURE dbo.SP_UpdateVehicleDiffClassify
    @Id INT,
    @DiffClassify INT
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE dbo.VehicleInspection
    SET DiffClassify = @DiffClassify,
        UpdatedDate = GETDATE()
    WHERE Id = @Id;

    SELECT @@ROWCOUNT AS Result;
END
GO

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
