-- #39: SP_GetListVehicleInspection trả GoodsType cho CartoFactory
SET NOCOUNT ON;

DECLARE @def nvarchar(max) = OBJECT_DEFINITION(OBJECT_ID(N'dbo.SP_GetListVehicleInspection'));
IF @def IS NULL
BEGIN
    RAISERROR(N'SP_GetListVehicleInspection not found', 16, 1);
    RETURN;
END

IF CHARINDEX(N'GoodsType', @def) > 0
BEGIN
    PRINT N'Skip: GoodsType already present';
    RETURN;
END

SET @def = REPLACE(@def, N'CREATE PROCEDURE', N'CREATE OR ALTER PROCEDURE');
SET @def = REPLACE(@def, N'CREATE  PROCEDURE', N'CREATE OR ALTER PROCEDURE');
SET @def = REPLACE(@def, N'CREATE   PROCEDURE', N'CREATE OR ALTER PROCEDURE');

IF CHARINDEX(N'CREATE OR ALTER PROCEDURE', @def) = 0
    SET @def = REPLACE(@def, N'CREATE PROC', N'CREATE OR ALTER PROC');

-- Thêm cột vào SELECT
IF CHARINDEX(N'ProtectNotes,', @def) > 0
    SET @def = REPLACE(@def,
        N'ProtectNotes,',
        N'ProtectNotes,' + CHAR(13) + CHAR(10) + NCHAR(9) + NCHAR(9) + N'V.GoodsType,' + CHAR(13) + CHAR(10) + NCHAR(9) + NCHAR(9) + N'ac9.Description AS GoodsTypeName,');
ELSE IF CHARINDEX(N'ProtectNotes', @def) > 0
    SET @def = REPLACE(@def,
        N'ProtectNotes',
        N'ProtectNotes,' + CHAR(13) + CHAR(10) + NCHAR(9) + NCHAR(9) + N'V.GoodsType,' + CHAR(13) + CHAR(10) + NCHAR(9) + NCHAR(9) + N'ac9.Description AS GoodsTypeName');

-- Thêm JOIN AllCode GOODS_TYPE
IF CHARINDEX(N'ac9', @def) = 0
BEGIN
    SET @def = REPLACE(@def,
        N'FROM VehicleInspection V',
        N'FROM VehicleInspection V' + CHAR(13) + CHAR(10) + NCHAR(9) + N'LEFT JOIN AllCode ac9 ON V.GoodsType = ac9.CodeValue AND ac9.Type = ''GOODS_TYPE''');
END

EXEC sp_executesql @def;
PRINT N'SP_GetListVehicleInspection patched with GoodsType';
GO
