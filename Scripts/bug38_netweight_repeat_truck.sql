-- Bug 38: NetWeightRepeat / NetWeightTruck trên B6 ListVehicles
SET NOCOUNT ON;

IF COL_LENGTH(N'dbo.VehicleInspection', N'NetWeightRepeat') IS NULL
BEGIN
    ALTER TABLE dbo.VehicleInspection ADD NetWeightRepeat DECIMAL(18, 2) NULL;
    PRINT N'Added VehicleInspection.NetWeightRepeat';
END

IF COL_LENGTH(N'dbo.VehicleInspection', N'NetWeightTruck') IS NULL
BEGIN
    ALTER TABLE dbo.VehicleInspection ADD NetWeightTruck DECIMAL(18, 2) NULL;
    PRINT N'Added VehicleInspection.NetWeightTruck';
END
GO

CREATE OR ALTER PROCEDURE dbo.SP_UpdateVehicleNetWeightRepeatTruck
    @Id INT,
    @NetWeightRepeat DECIMAL(18, 2) = NULL,
    @NetWeightTruck DECIMAL(18, 2) = NULL,
    @UpdatedBy INT = NULL,
    @Identity INT = NULL OUTPUT
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE dbo.VehicleInspection
    SET NetWeightRepeat = @NetWeightRepeat,
        NetWeightTruck = @NetWeightTruck,
        UpdatedBy = ISNULL(@UpdatedBy, UpdatedBy),
        UpdatedDate = GETDATE()
    WHERE Id = @Id;
    SET @Identity = @@ROWCOUNT;
END
GO

-- Patch SP_GetListVehicleListVehicles: thêm 2 cột nếu chưa có trong SELECT
DECLARE @def NVARCHAR(MAX) = OBJECT_DEFINITION(OBJECT_ID(N'dbo.SP_GetListVehicleListVehicles'));
IF @def IS NULL
BEGIN
    PRINT N'SP_GetListVehicleListVehicles not found — skip SELECT patch';
END
ELSE IF @def LIKE N'%NetWeightRepeat%'
BEGIN
    PRINT N'SP_GetListVehicleListVehicles already has NetWeightRepeat';
END
ELSE
BEGIN
    -- Chèn sau VehicleWeightOut trong SELECT
    IF CHARINDEX(N'VehicleWeightOut,', @def) > 0
        AND CHARINDEX(N'V.NetWeightRepeat', @def) = 0
    BEGIN
        SET @def = REPLACE(@def,
            N'VehicleWeightOut,',
            N'VehicleWeightOut,
		V.NetWeightRepeat,
		V.NetWeightTruck,');
        -- OBJECT_DEFINITION trả CREATE → đổi thành CREATE OR ALTER
        SET @def = STUFF(@def, 1, CHARINDEX(N'CREATE', @def), N'CREATE OR ALTER');
        EXEC sp_executesql @def;
        PRINT N'Patched SP_GetListVehicleListVehicles with NetWeightRepeat/NetWeightTruck';
    END
    ELSE
    BEGIN
        PRINT N'Could not patch SP_GetListVehicleListVehicles automatically — check SELECT list';
    END
END
GO
