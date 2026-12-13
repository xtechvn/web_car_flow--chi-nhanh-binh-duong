-- Reuse AudioPathMang khi đăng ký lại theo biển (sp_InsertVehicleInspection nhận @AudioPathMang)
SET NOCOUNT ON;

IF COL_LENGTH(N'dbo.VehicleInspection', N'AudioPathMang') IS NULL
    ALTER TABLE dbo.VehicleInspection ADD AudioPathMang NVARCHAR(500) NULL;
GO

CREATE OR ALTER PROC [dbo].[sp_InsertVehicleInspection]
(
@RecordNumber as INT = Null,
@CustomerName as NVARCHAR(500) = Null,
@VehicleNumber as VARCHAR(50) = Null,
@RegisterDateOnline as DATETIME = Null,
@DriverName as NVARCHAR(500) = Null,
@LicenseNumber as NVARCHAR(30) = Null,
@PhoneNumber as VARCHAR(20) = Null,
@VehicleLoad as NVARCHAR(50) = Null,
@VehicleStatus as INT = Null,
@LoadType as INT = Null,
@IssueCreateDate as DATETIME = Null,
@IssueUpdatedDate as DATETIME = Null,
@VehicleWeighingType as INT = Null,
@VehicleWeighingTimeComeIn as DATETIME = Null,
@VehicleWeighingTimeComeOut as DATETIME = Null,
@VehicleWeighingTimeComplete as DATETIME = Null,
@TroughType as INT = Null,
@VehicleTroughTimeComeIn as DATETIME = Null,
@VehicleTroughTimeComeOut as DATETIME = Null,
@VehicleTroughWeight as DECIMAL = Null,
@VehicleTroughStatus as INT = Null,
@CreatedBy as INT = Null,
@CreatedDate as DATETIME = Null,
@AudioPath as NVARCHAR(500) = Null,
@AudioPathMang as NVARCHAR(500) = Null,
@Identity INT OUT)
AS
insert into [dbo].[VehicleInspection] (
    RecordNumber,CustomerName,VehicleNumber,RegisterDateOnline,DriverName,LicenseNumber,PhoneNumber,VehicleLoad,VehicleStatus,LoadType,
    IssueCreateDate,IssueUpdatedDate,VehicleWeighingType,VehicleWeighingTimeComeIn,VehicleWeighingTimeComeOut,VehicleWeighingTimeComplete,
    TroughType,VehicleTroughTimeComeIn,VehicleTroughTimeComeOut,VehicleTroughWeight,VehicleTroughStatus,CreatedBy,CreatedDate,AudioPath,AudioPathMang)
values (
    @RecordNumber,@CustomerName,@VehicleNumber,@RegisterDateOnline,@DriverName,@LicenseNumber,@PhoneNumber,@VehicleLoad,@VehicleStatus,@LoadType,
    @IssueCreateDate,@IssueUpdatedDate,@VehicleWeighingType,@VehicleWeighingTimeComeIn,@VehicleWeighingTimeComeOut,@VehicleWeighingTimeComplete,
    @TroughType,@VehicleTroughTimeComeIn,@VehicleTroughTimeComeOut,@VehicleTroughWeight,@VehicleTroughStatus,@CreatedBy,ISNULL(@CreatedDate,GETDATE()),@AudioPath,@AudioPathMang);

select @Identity = SCOPE_IDENTITY();
GO
