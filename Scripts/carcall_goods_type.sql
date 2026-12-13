-- B5 CarCallList: trả GoodsType / GoodsTypeName (đã chọn ở B4)
DECLARE @def nvarchar(max) = OBJECT_DEFINITION(OBJECT_ID(N'dbo.SP_GetListVehicleCarCallList'));
IF @def IS NULL
BEGIN
    PRINT N'SP_GetListVehicleCarCallList not found';
END
ELSE IF CHARINDEX(N'GoodsType', @def) > 0
BEGIN
    PRINT N'Skip: GoodsType already in SP_GetListVehicleCarCallList';
END
ELSE
BEGIN
    DECLARE @upd nvarchar(max) = @def;
    SET @upd = REPLACE(@upd, N'CREATE PROCEDURE', N'ALTER PROCEDURE');
    SET @upd = REPLACE(@upd, N'CREATE OR ALTER PROCEDURE', N'ALTER PROCEDURE');

    -- Thêm cột sau ForkliftName (hoặc Note nếu thiếu Forklift)
    IF CHARINDEX(N'ForkliftName,', @upd) > 0
        SET @upd = REPLACE(@upd,
            N'ForkliftName,',
            N'ForkliftName,' + CHAR(13) + CHAR(10) + NCHAR(9) + NCHAR(9) +
            N'V.GoodsType,' + CHAR(13) + CHAR(10) + NCHAR(9) + NCHAR(9) +
            N'ac9.Description AS GoodsTypeName,');
    ELSE IF CHARINDEX(N'Note,', @upd) > 0
        SET @upd = REPLACE(@upd,
            N'Note,',
            N'Note,' + CHAR(13) + CHAR(10) + NCHAR(9) + NCHAR(9) +
            N'V.GoodsType,' + CHAR(13) + CHAR(10) + NCHAR(9) + NCHAR(9) +
            N'ac9.Description AS GoodsTypeName,');

    IF CHARINDEX(N'ac9.Type', @upd) = 0
        SET @upd = REPLACE(@upd,
            N'FROM VehicleInspection V',
            N'FROM VehicleInspection V' + CHAR(13) + CHAR(10) + NCHAR(9) +
            N'LEFT JOIN AllCode ac9 ON V.GoodsType = ac9.CodeValue AND ac9.Type = ''GOODS_TYPE''');

    EXEC sp_executesql @upd;
    PRINT N'SP_GetListVehicleCarCallList patched with GoodsType';
END
GO
