-- =============================================================================
-- Bổ sung cột Excel SAP cho ObdConfig (file obd_chuan_yyyy.xlsx)
-- Chạy trên DB đã có Scripts/obd_config.sql.
-- LoadingDate / Version = ngày dương lịch (fn_GetObdBusinessDate, reset 0h). Không lấy từ file.
-- FileLoadingDate = cột "Loading Date" trong Excel.
-- Script chạy lại được.
-- =============================================================================

-- 1. Thêm cột vào bảng (nullable để bản ghi cũ / thêm thủ công không bị vỡ)
IF COL_LENGTH(N'dbo.ObdConfig', N'FileLoadingDate') IS NULL
BEGIN
    ALTER TABLE dbo.ObdConfig ADD
        FileLoadingDate           DATE            NULL,
        ShipToParty               NVARCHAR(50)    NULL,
        ShipToPartyName           NVARCHAR(200)   NULL,
        Material                  NVARCHAR(50)    NULL,
        ItemDescription           NVARCHAR(500)   NULL,
        DeliveryQuantity          DECIMAL(18,3)   NULL,
        Batch                     NVARCHAR(50)    NULL,
        TotalWeight               DECIMAL(18,3)   NULL,
        PurchasingDocument        NVARCHAR(50)    NULL,
        FileCreatedBy             NVARCHAR(50)    NULL,
        ShippingPoint             NVARCHAR(50)    NULL,
        GoodsMovementSts          NVARCHAR(20)    NULL,
        ActualGoodsMovementDate   DATE            NULL;
END
GO

-- 2. Recreate TVP: SQL Server không ALTER TYPE được
IF OBJECT_ID(N'dbo.SP_InsertObdConfigFromExcel', N'P') IS NOT NULL
    DROP PROCEDURE dbo.SP_InsertObdConfigFromExcel;
GO
IF TYPE_ID(N'dbo.ObdConfigImportType') IS NOT NULL
    DROP TYPE dbo.ObdConfigImportType;
GO
CREATE TYPE dbo.ObdConfigImportType AS TABLE
(
    RowNumber                 INT            NOT NULL,
    Delivery                  BIGINT         NOT NULL,
    NetWeight                 DECIMAL(18,3)  NOT NULL,
    FileLoadingDate           DATE           NULL,
    ShipToParty               NVARCHAR(50)   NULL,
    ShipToPartyName           NVARCHAR(200)  NULL,
    Material                  NVARCHAR(50)   NULL,
    ItemDescription           NVARCHAR(500)  NULL,
    DeliveryQuantity          DECIMAL(18,3)  NULL,
    Batch                     NVARCHAR(50)   NULL,
    TotalWeight               DECIMAL(18,3)  NULL,
    PurchasingDocument        NVARCHAR(50)   NULL,
    FileCreatedBy             NVARCHAR(50)   NULL,
    ShippingPoint             NVARCHAR(50)   NULL,
    GoodsMovementSts          NVARCHAR(20)   NULL,
    ActualGoodsMovementDate   DATE           NULL
);
GO

-- 3. Import Excel: mỗi lần là version mới của ngày nghiệp vụ
IF OBJECT_ID(N'dbo.SP_InsertObdConfigFromExcel', N'P') IS NOT NULL
    DROP PROCEDURE dbo.SP_InsertObdConfigFromExcel;
GO
CREATE PROCEDURE dbo.SP_InsertObdConfigFromExcel
    @Rows      dbo.ObdConfigImportType READONLY,
    @UserId    INT,
    @FileName  NVARCHAR(255) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @Now DATETIME = GETDATE();
    DECLARE @LoadingDate DATE = dbo.fn_GetObdBusinessDate(@Now);
    DECLARE @Version INT, @TotalRow INT, @LockResult INT;
    DECLARE @LockName NVARCHAR(100) = N'ObdConfig_' + CONVERT(CHAR(8), @LoadingDate, 112);

    IF NOT EXISTS (SELECT 1 FROM @Rows)
    BEGIN
        SELECT -1 AS Result, N'File không có dữ liệu' AS [Message], @LoadingDate AS LoadingDate, 0 AS [Version], 0 AS TotalRow;
        RETURN;
    END

    BEGIN TRY
        BEGIN TRANSACTION;

        EXEC @LockResult = sp_getapplock @Resource = @LockName, @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 15000;
        IF @LockResult < 0
        BEGIN
            ROLLBACK TRANSACTION;
            SELECT -2 AS Result, N'Hệ thống đang xử lý một lần import khác, vui lòng thử lại' AS [Message], @LoadingDate AS LoadingDate, 0 AS [Version], 0 AS TotalRow;
            RETURN;
        END

        SELECT @Version = ISNULL(MAX([Version]), 0) + 1
        FROM dbo.ObdConfig
        WHERE LoadingDate = @LoadingDate;

        INSERT INTO dbo.ObdConfig
        (
            Delivery, NetWeight, LoadingDate, [Version],
            FileLoadingDate, ShipToParty, ShipToPartyName, Material, ItemDescription,
            DeliveryQuantity, Batch, TotalWeight, PurchasingDocument, FileCreatedBy,
            ShippingPoint, GoodsMovementSts, ActualGoodsMovementDate,
            UserCreateID, CreateDate
        )
        SELECT
            Delivery, NetWeight, @LoadingDate, @Version,
            FileLoadingDate, ShipToParty, ShipToPartyName, Material, ItemDescription,
            DeliveryQuantity, Batch, TotalWeight, PurchasingDocument, FileCreatedBy,
            ShippingPoint, GoodsMovementSts, ActualGoodsMovementDate,
            @UserId, @Now
        FROM @Rows
        ORDER BY RowNumber;

        SET @TotalRow = @@ROWCOUNT;

        INSERT INTO dbo.ObdConfigLog ([Action], LoadingDate, [Version], [FileName], TotalRow, UserId, CreateDate)
        VALUES (1, @LoadingDate, @Version, @FileName, @TotalRow, @UserId, @Now);

        COMMIT TRANSACTION;

        SELECT 1 AS Result, N'Import thành công' AS [Message], @LoadingDate AS LoadingDate, @Version AS [Version], @TotalRow AS TotalRow;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END
GO

-- 4. Danh sách + chi tiết: trả thêm cột Excel
IF OBJECT_ID(N'dbo.SP_GetListObdConfig', N'P') IS NOT NULL
    DROP PROCEDURE dbo.SP_GetListObdConfig;
GO
CREATE PROCEDURE dbo.SP_GetListObdConfig
    @LoadingDate  DATE,
    @Version      INT,
    @Delivery     VARCHAR(20) = NULL,
    @PageIndex    INT = 1,
    @PageSize     INT = 20
AS
BEGIN
    SET NOCOUNT ON;

    IF @PageIndex IS NULL OR @PageIndex < 1 SET @PageIndex = 1;
    IF @PageSize IS NULL OR @PageSize < 1 SET @PageSize = 20;
    SET @Delivery = NULLIF(LTRIM(RTRIM(@Delivery)), '');

    SELECT o.ObdId,
           o.Delivery,
           o.NetWeight,
           o.LoadingDate,
           o.[Version],
           o.FileLoadingDate,
           o.ShipToParty,
           o.ShipToPartyName,
           o.Material,
           o.ItemDescription,
           o.DeliveryQuantity,
           o.Batch,
           o.TotalWeight,
           o.PurchasingDocument,
           o.FileCreatedBy,
           o.ShippingPoint,
           o.GoodsMovementSts,
           o.ActualGoodsMovementDate,
           o.UserCreateID,
           o.UserUpdateID,
           o.CreateDate,
           o.UpdateLast,
           uc.UserName AS UserCreateName,
           uu.UserName AS UserUpdateName,
           COUNT(1) OVER () AS TotalRow
    FROM dbo.ObdConfig o
    LEFT JOIN dbo.[User] uc ON uc.Id = o.UserCreateID
    LEFT JOIN dbo.[User] uu ON uu.Id = o.UserUpdateID
    WHERE o.LoadingDate = @LoadingDate
      AND o.[Version] = @Version
      AND (@Delivery IS NULL OR CAST(o.Delivery AS VARCHAR(20)) LIKE '%' + @Delivery + '%')
    ORDER BY o.ObdId
    OFFSET (@PageIndex - 1) * @PageSize ROWS
    FETCH NEXT @PageSize ROWS ONLY;
END
GO

IF OBJECT_ID(N'dbo.SP_GetObdConfigById', N'P') IS NOT NULL
    DROP PROCEDURE dbo.SP_GetObdConfigById;
GO
CREATE PROCEDURE dbo.SP_GetObdConfigById
    @ObdId BIGINT
AS
BEGIN
    SET NOCOUNT ON;

    SELECT o.ObdId,
           o.Delivery,
           o.NetWeight,
           o.LoadingDate,
           o.[Version],
           o.FileLoadingDate,
           o.ShipToParty,
           o.ShipToPartyName,
           o.Material,
           o.ItemDescription,
           o.DeliveryQuantity,
           o.Batch,
           o.TotalWeight,
           o.PurchasingDocument,
           o.FileCreatedBy,
           o.ShippingPoint,
           o.GoodsMovementSts,
           o.ActualGoodsMovementDate,
           o.UserCreateID,
           o.UserUpdateID,
           o.CreateDate,
           o.UpdateLast,
           uc.UserName AS UserCreateName,
           uu.UserName AS UserUpdateName
    FROM dbo.ObdConfig o
    LEFT JOIN dbo.[User] uc ON uc.Id = o.UserCreateID
    LEFT JOIN dbo.[User] uu ON uu.Id = o.UserUpdateID
    WHERE o.ObdId = @ObdId;
END
GO
