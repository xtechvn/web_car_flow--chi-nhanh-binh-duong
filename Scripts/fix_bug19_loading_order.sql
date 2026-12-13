-- Bug 19: Lưu số TT Đăng tài (LoadingOrder) tăng dần, không reset khi chuyển xuống.
-- Từ B2 trở đi dùng LoadingOrder làm STT (fallback RecordNumber).
SET NOCOUNT ON;

IF COL_LENGTH(N'dbo.VehicleInspection', N'LoadingOrder') IS NULL
BEGIN
    ALTER TABLE dbo.VehicleInspection ADD LoadingOrder INT NULL;
    PRINT N'Added VehicleInspection.LoadingOrder';
END
ELSE
    PRINT N'LoadingOrder already exists';
GO

-- Gán LoadingOrder lần đầu (khi đã có VehicleArrivalDate). An toàn gọi lại.
CREATE OR ALTER PROCEDURE dbo.SP_AssignVehicleLoadingOrder
    @Id INT
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    IF @Id IS NULL OR @Id <= 0
    BEGIN
        SELECT CAST(NULL AS INT) AS LoadingOrder;
        RETURN;
    END

    BEGIN TRAN;

    DECLARE @arrival DATETIME =
        (SELECT VehicleArrivalDate FROM dbo.VehicleInspection WITH (UPDLOCK, ROWLOCK) WHERE Id = @Id);

    IF @arrival IS NULL
    BEGIN
        COMMIT TRAN;
        SELECT CAST(NULL AS INT) AS LoadingOrder;
        RETURN;
    END

    -- Đã có số thì giữ nguyên
    DECLARE @existing INT =
        (SELECT LoadingOrder FROM dbo.VehicleInspection WHERE Id = @Id);
    IF @existing IS NOT NULL AND @existing > 0
    BEGIN
        COMMIT TRAN;
        SELECT @existing AS LoadingOrder;
        RETURN;
    END

    -- Cùng đợt: sau mốc TIME_RESET−5p của ngày trước (giống cửa sổ list)
    DECLARE @timeReset TIME =
        (SELECT TOP 1 CAST(UpdateTime AS TIME) FROM dbo.AllCode WHERE [Type] = N'TIME_RESET');
    IF @timeReset IS NULL SET @timeReset = '17:55';

    DECLARE @periodStart DATETIME =
        DATEADD(MINUTE, -5, DATEADD(DAY, -1,
            DATETIMEFROMPARTS(YEAR(@arrival), MONTH(@arrival), DAY(@arrival),
                DATEPART(HOUR, @timeReset), DATEPART(MINUTE, @timeReset), 0, 0)));

    DECLARE @next INT;
    SELECT @next = ISNULL(MAX(LoadingOrder), 0) + 1
    FROM dbo.VehicleInspection WITH (UPDLOCK, HOLDLOCK)
    WHERE VehicleArrivalDate IS NOT NULL
      AND VehicleArrivalDate >= @periodStart
      AND LoadingOrder IS NOT NULL;

    UPDATE dbo.VehicleInspection
    SET LoadingOrder = @next
    WHERE Id = @Id
      AND (LoadingOrder IS NULL OR LoadingOrder <= 0);

    COMMIT TRAN;
    SELECT @next AS LoadingOrder;
END
GO

-- Backfill xe đã có VehicleArrivalDate nhưng chưa có LoadingOrder (theo giờ đến tăng dần)
;WITH Need AS (
    SELECT Id,
           ROW_NUMBER() OVER (
               PARTITION BY CAST(VehicleArrivalDate AS DATE)
               ORDER BY VehicleArrivalDate ASC, Id ASC
           ) AS rn
    FROM dbo.VehicleInspection
    WHERE VehicleArrivalDate IS NOT NULL
      AND (LoadingOrder IS NULL OR LoadingOrder <= 0)
),
Base AS (
    SELECT CAST(VehicleArrivalDate AS DATE) AS d, ISNULL(MAX(LoadingOrder), 0) AS mx
    FROM dbo.VehicleInspection
    WHERE VehicleArrivalDate IS NOT NULL
      AND LoadingOrder IS NOT NULL
      AND LoadingOrder > 0
    GROUP BY CAST(VehicleArrivalDate AS DATE)
)
UPDATE v
SET LoadingOrder = ISNULL(b.mx, 0) + n.rn
FROM dbo.VehicleInspection v
INNER JOIN Need n ON n.Id = v.Id
LEFT JOIN Base b ON b.d = CAST(v.VehicleArrivalDate AS DATE);

PRINT N'Backfill LoadingOrder done';
GO

-- Patch sp_UpdateVehicleInspection
DECLARE @upd NVARCHAR(MAX) = OBJECT_DEFINITION(OBJECT_ID(N'dbo.sp_UpdateVehicleInspection'));
DECLARE @pos INT;
IF @upd IS NOT NULL AND CHARINDEX(N'LoadingOrder', @upd) = 0
BEGIN
    SET @pos = PATINDEX(N'%CREATE%PROC%', @upd);
    IF @pos > 0 SET @upd = STUFF(@upd, @pos, 6, N'ALTER');
    SET @upd = REPLACE(@upd, N'@GoodsType AS INT = Null',
        N'@GoodsType AS INT = Null,
@LoadingOrder AS INT = Null');
    SET @upd = REPLACE(@upd, N'GoodsType=ISNULL(@GoodsType, GoodsType)',
        N'GoodsType=ISNULL(@GoodsType, GoodsType),
		LoadingOrder=ISNULL(@LoadingOrder, LoadingOrder)');
    EXEC sp_executesql @upd;
    PRINT N'Patched sp_UpdateVehicleInspection';
END
ELSE
    PRINT N'sp_UpdateVehicleInspection skip';
GO

-- Patch list SPs: thêm LoadingOrder cạnh RecordNumber
DECLARE @name SYSNAME, @def NVARCHAR(MAX), @pos2 INT;
DECLARE names CURSOR LOCAL FAST_FORWARD FOR
    SELECT p.name
    FROM sys.procedures p
    WHERE p.name IN (
        N'SP_GetListVehicleProcessingIsLoading',
        N'SP_GetListVehicleCallTheScale',
        N'SP_GetListVehicleCarCallList',
        N'SP_GetListVehicleWeighedInput',
        N'SP_GetListVehicleListVehicles',
        N'SP_GetListVehicleInspection'
    );

OPEN names;
FETCH NEXT FROM names INTO @name;
WHILE @@FETCH_STATUS = 0
BEGIN
    SET @def = OBJECT_DEFINITION(OBJECT_ID(N'dbo.' + @name));
    IF @def IS NOT NULL AND CHARINDEX(N'LoadingOrder', @def) = 0 AND CHARINDEX(N'RecordNumber', @def) > 0
    BEGIN
        SET @pos2 = PATINDEX(N'%CREATE%PROC%', @def);
        IF @pos2 > 0 SET @def = STUFF(@def, @pos2, 6, N'ALTER');
        -- Chỉ thay lần đầu RecordNumber trong SELECT list (tránh ORDER BY)
        SET @def = REPLACE(@def, N'RecordNumber,', N'RecordNumber, LoadingOrder,');
        BEGIN TRY
            EXEC sp_executesql @def;
            PRINT N'Patched ' + @name;
        END TRY
        BEGIN CATCH
            PRINT N'Fail ' + @name + N': ' + ERROR_MESSAGE();
        END CATCH
    END
    ELSE
        PRINT N'Skip ' + @name;
    FETCH NEXT FROM names INTO @name;
END
CLOSE names;
DEALLOCATE names;
GO

PRINT N'fix_bug19_loading_order applied';
GO
