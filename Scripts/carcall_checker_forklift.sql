-- #20: Kiểm đếm + Xe nâng trên gọi xe vào máng. Chạy lại được.
SET NOCOUNT ON;

IF COL_LENGTH(N'dbo.VehicleInspection', N'CheckerName') IS NULL
    ALTER TABLE dbo.VehicleInspection ADD CheckerName NVARCHAR(200) NULL;
IF COL_LENGTH(N'dbo.VehicleInspection', N'ForkliftName') IS NULL
    ALTER TABLE dbo.VehicleInspection ADD ForkliftName NVARCHAR(200) NULL;
GO

CREATE OR ALTER PROC dbo.sp_UpdateVehicleCheckerForklift
    @Id INT,
    @CheckerName NVARCHAR(200) = NULL,
    @ForkliftName NVARCHAR(200) = NULL,
    @Identity INT = NULL OUT
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE dbo.VehicleInspection
    SET CheckerName = CASE WHEN @CheckerName IS NULL THEN CheckerName ELSE @CheckerName END,
        ForkliftName = CASE WHEN @ForkliftName IS NULL THEN ForkliftName ELSE @ForkliftName END,
        UpdatedDate = GETDATE()
    WHERE Id = @Id;
    SELECT @Identity = @Id;
END
GO

-- Trả CheckerName, ForkliftName trên các SP danh sách/chi tiết đang select V.Note
DECLARE @name SYSNAME, @def NVARCHAR(MAX), @pos INT;
DECLARE names CURSOR LOCAL FAST_FORWARD FOR
    SELECT p.name
    FROM sys.procedures p
    WHERE p.name IN (
        N'SP_GetListVehicleCarCallList',
        N'SP_GetDetailtVehicleInspection',
        N'SP_GetListVehicleCallTheScale',
        N'SP_GetListVehicleWeighedInput',
        N'SP_GetListVehicleListVehicles',
        N'SP_GetListVehicleProcessingIsLoading'
    );

OPEN names;
FETCH NEXT FROM names INTO @name;
WHILE @@FETCH_STATUS = 0
BEGIN
    SET @def = OBJECT_DEFINITION(OBJECT_ID(N'dbo.' + @name));
    IF @def IS NOT NULL AND CHARINDEX(N'CheckerName', @def) = 0 AND CHARINDEX(N'V.Note', @def) > 0
    BEGIN
        SET @pos = PATINDEX(N'%CREATE%PROC%', @def);
        IF @pos > 0 SET @def = STUFF(@def, @pos, 6, N'ALTER');
        SET @def = REPLACE(@def, N'V.Note', N'V.Note, V.CheckerName, V.ForkliftName');
        BEGIN TRY
            EXEC sp_executesql @def;
            PRINT N'Patched ' + @name;
        END TRY
        BEGIN CATCH
            PRINT N'Khong patch duoc ' + @name + N': ' + ERROR_MESSAGE();
        END CATCH
    END
    ELSE
        PRINT N'Skip ' + @name;
    FETCH NEXT FROM names INTO @name;
END
CLOSE names;
DEALLOCATE names;
GO
