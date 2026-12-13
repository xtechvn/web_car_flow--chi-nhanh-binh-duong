-- Bug 22: AudioPathMang (audio biển gọi máng) + AllCode TROUGH_AUDIO (1..8)
SET NOCOUNT ON;

IF COL_LENGTH(N'dbo.VehicleInspection', N'AudioPathMang') IS NULL
    ALTER TABLE dbo.VehicleInspection ADD AudioPathMang NVARCHAR(500) NULL;
GO

-- Nới Description nếu URL dài
IF EXISTS (
    SELECT 1 FROM sys.columns
    WHERE object_id = OBJECT_ID(N'dbo.AllCode') AND name = N'Description' AND max_length < 1000
)
    ALTER TABLE dbo.AllCode ALTER COLUMN Description NVARCHAR(1000) NULL;
GO

-- Placeholder AllCode — user thay Description bằng URL thật sau khi gen 8 file
IF NOT EXISTS (SELECT 1 FROM dbo.AllCode WHERE [Type] = N'TROUGH_AUDIO')
BEGIN
    INSERT INTO dbo.AllCode ([Type], CodeValue, Description, OrderNo, CreateDate, Status)
    VALUES
     (N'TROUGH_AUDIO', 1, N'', 1, GETDATE(), 1),
     (N'TROUGH_AUDIO', 2, N'', 2, GETDATE(), 1),
     (N'TROUGH_AUDIO', 3, N'', 3, GETDATE(), 1),
     (N'TROUGH_AUDIO', 4, N'', 4, GETDATE(), 1),
     (N'TROUGH_AUDIO', 5, N'', 5, GETDATE(), 1),
     (N'TROUGH_AUDIO', 6, N'', 6, GETDATE(), 1),
     (N'TROUGH_AUDIO', 7, N'', 7, GETDATE(), 1),
     (N'TROUGH_AUDIO', 8, N'', 8, GETDATE(), 1);
END
GO

-- Patch SP_GetListVehicleCarCallList trả AudioPathMang
DECLARE @def nvarchar(max) = OBJECT_DEFINITION(OBJECT_ID(N'dbo.SP_GetListVehicleCarCallList'));
IF @def IS NULL
    PRINT N'SP_GetListVehicleCarCallList not found';
ELSE IF CHARINDEX(N'AudioPathMang', @def) > 0
    PRINT N'Skip: AudioPathMang already in SP_GetListVehicleCarCallList';
ELSE
BEGIN
    SET @def = REPLACE(@def, N'CREATE PROCEDURE', N'CREATE OR ALTER PROCEDURE');
    SET @def = REPLACE(@def, N'CREATE  PROCEDURE', N'CREATE OR ALTER PROCEDURE');
    SET @def = REPLACE(@def, N'CREATE   PROCEDURE', N'CREATE OR ALTER PROCEDURE');
    IF CHARINDEX(N'CREATE OR ALTER PROCEDURE', @def) = 0
        SET @def = REPLACE(@def, N'CREATE PROC', N'CREATE OR ALTER PROC');

    IF CHARINDEX(N'AudioPath,', @def) > 0
        SET @def = REPLACE(@def, N'AudioPath,', N'AudioPath, AudioPathMang,');
    ELSE IF CHARINDEX(N'V.AudioPath', @def) > 0
        SET @def = REPLACE(@def, N'V.AudioPath', N'V.AudioPath, V.AudioPathMang');

    BEGIN TRY
        EXEC sp_executesql @def;
        PRINT N'SP_GetListVehicleCarCallList patched with AudioPathMang';
    END TRY
    BEGIN CATCH
        PRINT N'Patch fail: ' + ERROR_MESSAGE();
    END CATCH
END
GO

PRINT N'audio_path_mang_trough applied';
GO
