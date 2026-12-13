-- =============================================================================
-- Ràng buộc: 1 mã OBD (Delivery) chỉ gắn 1 xe trong cửa sổ trước TIME_RESET.
-- Cập nhật SP_InsertVehicleInspectionObd + SP_SuggestObdConfigLatest.
-- Chạy lại được.
-- =============================================================================
SET NOCOUNT ON;
GO

-- ---------------------------------------------------------------------------
-- Suggest: loại mã OBD đã gắn xe khác trong cửa sổ cutoff
-- ---------------------------------------------------------------------------
IF OBJECT_ID(N'dbo.SP_SuggestObdConfigLatest', N'P') IS NOT NULL
    DROP PROCEDURE dbo.SP_SuggestObdConfigLatest;
GO
CREATE PROCEDURE dbo.SP_SuggestObdConfigLatest
    @Keyword VARCHAR(20) = NULL,
    @Top     INT = 20,
    @ExcludeVehicleInspectionId INT = NULL  -- xe đang nhập: vẫn hiện mã đã gắn trên chính nó? Không — đã filter ở FE. Ở đây loại mã gắn xe KHÁC.
AS
BEGIN
    SET NOCOUNT ON;

    IF @Top IS NULL OR @Top < 1 SET @Top = 20;
    IF @Top > 50 SET @Top = 50;
    SET @Keyword = NULLIF(LTRIM(RTRIM(@Keyword)), '');

    DECLARE @LoadingDate DATE = dbo.fn_GetObdBusinessDate(GETDATE());
    DECLARE @Version INT;
    SELECT @Version = MAX([Version]) FROM dbo.ObdConfig WHERE LoadingDate = @LoadingDate;

    DECLARE @Cutoff DATETIME =
        CAST(CAST(GETDATE() AS DATE) AS DATETIME)
        + ISNULL(
            (SELECT TOP 1 CAST(CONVERT(varchar(5), UpdateTime, 108) AS DATETIME)
             FROM dbo.AllCode WHERE [Type] = 'TIME_RESET' AND UpdateTime IS NOT NULL ORDER BY OrderNo, Id),
            CAST('17:55' AS DATETIME)
          );

    DECLARE @PrevDateTime DATETIME =
    (
        SELECT TOP 1 RegisterDateOnline
        FROM dbo.VehicleInspection
        WHERE RegisterDateOnline > DATEADD(MINUTE, -5, DATEADD(DAY, -1, @Cutoff))
          AND RecordNumber = 1
        ORDER BY RecordNumber ASC
    );
    IF @PrevDateTime IS NULL
    BEGIN
        SET @PrevDateTime =
        (
            SELECT TOP 1 RegisterDateOnline
            FROM dbo.VehicleInspection
            WHERE CAST(RegisterDateOnline AS DATE) = CAST(@Cutoff AS DATE)
            ORDER BY RecordNumber ASC
        );
    END
    IF @PrevDateTime IS NULL
        SET @PrevDateTime = DATEADD(DAY, -1, @Cutoff);

    IF @Version IS NULL
    BEGIN
        SELECT CAST(NULL AS BIGINT) AS ObdId,
               CAST(NULL AS BIGINT) AS Delivery,
               CAST(NULL AS DECIMAL(18,3)) AS NetWeight,
               CAST(NULL AS DATE) AS LoadingDate,
               CAST(NULL AS INT) AS [Version]
        WHERE 1 = 0;
        RETURN;
    END

    ;WITH UsedDelivery AS (
        SELECT DISTINCT x.Delivery
        FROM dbo.VehicleInspectionObd x
        INNER JOIN dbo.VehicleInspection v ON v.Id = x.VehicleInspectionId
        WHERE (@ExcludeVehicleInspectionId IS NULL OR x.VehicleInspectionId <> @ExcludeVehicleInspectionId)
          AND (
                (v.RegisterDateOnline BETWEEN @PrevDateTime AND @Cutoff)
             OR (v.VehicleStatus = 0 AND CAST(v.RegisterDateOnline AS DATE) >= CAST(GETDATE() AS DATE))
          )
    )
    SELECT TOP (@Top)
           MAX(o.ObdId) AS ObdId,
           o.Delivery,
           SUM(o.NetWeight) AS NetWeight,
           MAX(o.LoadingDate) AS LoadingDate,
           MAX(o.[Version]) AS [Version]
    FROM dbo.ObdConfig o
    WHERE o.LoadingDate = @LoadingDate
      AND o.[Version] = @Version
      AND (@Keyword IS NULL OR CAST(o.Delivery AS VARCHAR(20)) LIKE '%' + @Keyword + '%')
      AND NOT EXISTS (SELECT 1 FROM UsedDelivery u WHERE u.Delivery = o.Delivery)
    GROUP BY o.Delivery
    ORDER BY o.Delivery;
END
GO

-- ---------------------------------------------------------------------------
-- Insert: chặn gắn nếu mã đã dùng trên xe khác trong cửa sổ cutoff
-- ---------------------------------------------------------------------------
IF OBJECT_ID(N'dbo.SP_InsertVehicleInspectionObd', N'P') IS NOT NULL
    DROP PROCEDURE dbo.SP_InsertVehicleInspectionObd;
GO
CREATE PROCEDURE dbo.SP_InsertVehicleInspectionObd
    @VehicleInspectionId INT,
    @ObdId               BIGINT,
    @UserId              INT
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @Delivery BIGINT;
    DECLARE @NetWeight DECIMAL(18,3) = 0;
    DECLARE @LoadingDate DATE = dbo.fn_GetObdBusinessDate(GETDATE());
    DECLARE @Version INT = (SELECT MAX([Version]) FROM dbo.ObdConfig WHERE LoadingDate = @LoadingDate);

    SELECT @Delivery = Delivery
    FROM dbo.ObdConfig
    WHERE ObdId = @ObdId;

    IF @Delivery IS NULL
    BEGIN
        SELECT -1 AS Result, N'Không tìm thấy mã OBD' AS [Message], CAST(NULL AS BIGINT) AS Id, CAST(NULL AS BIGINT) AS Delivery, CAST(0 AS DECIMAL(18,3)) AS NetWeight;
        RETURN;
    END

    -- Đã gắn trên chính xe này
    IF EXISTS (
        SELECT 1 FROM dbo.VehicleInspectionObd
        WHERE VehicleInspectionId = @VehicleInspectionId AND Delivery = @Delivery
    )
    BEGIN
        SELECT 0 AS Result, N'Mã OBD đã được gắn cho xe này' AS [Message], CAST(NULL AS BIGINT) AS Id, @Delivery AS Delivery, CAST(0 AS DECIMAL(18,3)) AS NetWeight;
        RETURN;
    END

    DECLARE @Cutoff DATETIME =
        CAST(CAST(GETDATE() AS DATE) AS DATETIME)
        + ISNULL(
            (SELECT TOP 1 CAST(CONVERT(varchar(5), UpdateTime, 108) AS DATETIME)
             FROM dbo.AllCode WHERE [Type] = 'TIME_RESET' AND UpdateTime IS NOT NULL ORDER BY OrderNo, Id),
            CAST('17:55' AS DATETIME)
          );

    DECLARE @PrevDateTime DATETIME =
    (
        SELECT TOP 1 RegisterDateOnline
        FROM dbo.VehicleInspection
        WHERE RegisterDateOnline > DATEADD(MINUTE, -5, DATEADD(DAY, -1, @Cutoff))
          AND RecordNumber = 1
        ORDER BY RecordNumber ASC
    );
    IF @PrevDateTime IS NULL
    BEGIN
        SET @PrevDateTime =
        (
            SELECT TOP 1 RegisterDateOnline
            FROM dbo.VehicleInspection
            WHERE CAST(RegisterDateOnline AS DATE) = CAST(@Cutoff AS DATE)
            ORDER BY RecordNumber ASC
        );
    END
    IF @PrevDateTime IS NULL
        SET @PrevDateTime = DATEADD(DAY, -1, @Cutoff);

    -- Đã gắn trên xe khác trong cửa sổ trước cutoff
    DECLARE @OtherVehicleNumber NVARCHAR(50);
    DECLARE @OtherVehicleId INT;

    SELECT TOP 1
        @OtherVehicleId = v.Id,
        @OtherVehicleNumber = v.VehicleNumber
    FROM dbo.VehicleInspectionObd x
    INNER JOIN dbo.VehicleInspection v ON v.Id = x.VehicleInspectionId
    WHERE x.Delivery = @Delivery
      AND x.VehicleInspectionId <> @VehicleInspectionId
      AND (
            (v.RegisterDateOnline BETWEEN @PrevDateTime AND @Cutoff)
         OR (v.VehicleStatus = 0 AND CAST(v.RegisterDateOnline AS DATE) >= CAST(GETDATE() AS DATE))
      );

    IF @OtherVehicleId IS NOT NULL
    BEGIN
        SELECT -2 AS Result,
               N'Mã OBD ' + CAST(@Delivery AS NVARCHAR(30)) + N' đã gắn trên xe ' + ISNULL(@OtherVehicleNumber, CAST(@OtherVehicleId AS NVARCHAR(20))) + N' (trong ca hiện tại). Mỗi mã chỉ dùng cho 1 xe.' AS [Message],
               CAST(NULL AS BIGINT) AS Id,
               @Delivery AS Delivery,
               CAST(0 AS DECIMAL(18,3)) AS NetWeight;
        RETURN;
    END

    IF @Version IS NOT NULL
    BEGIN
        SELECT @NetWeight = SUM(NetWeight)
        FROM dbo.ObdConfig
        WHERE LoadingDate = @LoadingDate AND [Version] = @Version AND Delivery = @Delivery;
    END

    INSERT INTO dbo.VehicleInspectionObd (VehicleInspectionId, ObdId, Delivery, UserCreateID, CreateDate)
    VALUES (@VehicleInspectionId, @ObdId, @Delivery, @UserId, GETDATE());

    SELECT 1 AS Result,
           N'Đã gắn OBD' AS [Message],
           CAST(SCOPE_IDENTITY() AS BIGINT) AS Id,
           @Delivery AS Delivery,
           ISNULL(@NetWeight, 0) AS NetWeight;
END
GO
