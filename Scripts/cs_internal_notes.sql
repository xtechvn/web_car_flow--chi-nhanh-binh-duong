-- Cột CS nội bộ (tách với CSNotes / CS ghi chú). Chạy lại được.
SET NOCOUNT ON;

IF COL_LENGTH(N'dbo.VehicleInspection', N'CSInternalNotes') IS NULL
BEGIN
    ALTER TABLE dbo.VehicleInspection ADD CSInternalNotes NVARCHAR(500) NULL;
END
GO

-- OBJECT_DEFINITION thường có comment rồi "CREATE   PROC" — đổi CREATE -> ALTER tại vị trí đó.
DECLARE @upd NVARCHAR(MAX) = OBJECT_DEFINITION(OBJECT_ID(N'dbo.sp_UpdateVehicleInspection'));
DECLARE @pos INT;
IF @upd IS NOT NULL AND CHARINDEX(N'CSInternalNotes', @upd) = 0
BEGIN
    SET @pos = PATINDEX(N'%CREATE%PROC%', @upd);
    IF @pos > 0 SET @upd = STUFF(@upd, @pos, 6, N'ALTER');
    SET @upd = REPLACE(@upd, N'@CSNotes AS NVARCHAR(500) = Null',
        N'@CSNotes AS NVARCHAR(500) = Null,
@CSInternalNotes AS NVARCHAR(500) = Null');
    SET @upd = REPLACE(@upd, N'@CSNotes NVARCHAR(500) = Null',
        N'@CSNotes NVARCHAR(500) = Null,
@CSInternalNotes NVARCHAR(500) = Null');
    SET @upd = REPLACE(@upd, N'CSNotes=@CSNotes',
        N'CSNotes=@CSNotes,
		CSInternalNotes=ISNULL(@CSInternalNotes, CSInternalNotes)');
    EXEC sp_executesql @upd;
    PRINT N'Patched sp_UpdateVehicleInspection';
END
ELSE
    PRINT N'sp_UpdateVehicleInspection already has CSInternalNotes or missing';
GO

DECLARE @name SYSNAME, @def NVARCHAR(MAX), @pos2 INT;
DECLARE names CURSOR LOCAL FAST_FORWARD FOR
    SELECT p.name
    FROM sys.procedures p
    WHERE p.name IN (
        N'SP_GetListVehicleProcessingIsLoading',
        N'SP_GetDetailtVehicleInspection',
        N'SP_GetListVehicleWeighedInput'
    );

OPEN names;
FETCH NEXT FROM names INTO @name;
WHILE @@FETCH_STATUS = 0
BEGIN
    SET @def = OBJECT_DEFINITION(OBJECT_ID(N'dbo.' + @name));
    IF @def IS NOT NULL AND CHARINDEX(N'CSInternalNotes', @def) = 0 AND CHARINDEX(N'CSNotes', @def) > 0
    BEGIN
        SET @pos2 = PATINDEX(N'%CREATE%PROC%', @def);
        IF @pos2 > 0 SET @def = STUFF(@def, @pos2, 6, N'ALTER');
        SET @def = REPLACE(@def, N'V.CSNotes', N'V.CSNotes, V.CSInternalNotes');
        SET @def = REPLACE(@def, N',CSNotes,', N',CSNotes, CSInternalNotes,');
        SET @def = REPLACE(@def, NCHAR(13) + NCHAR(10) + NCHAR(9) + NCHAR(9) + N'CSNotes,',
            NCHAR(13) + NCHAR(10) + NCHAR(9) + NCHAR(9) + N'CSNotes, CSInternalNotes,');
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
