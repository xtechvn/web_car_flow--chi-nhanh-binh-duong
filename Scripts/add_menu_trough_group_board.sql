-- Card Home + tìm chức năng: Danh sách xe đã gọi vào máng (/ListCar/TroughGroupBoard)
-- Parent trang chủ = Menu Id 115 (cùng pattern add_menu_obd_setting.sql)

SET XACT_ABORT ON;
BEGIN TRANSACTION;

DECLARE @HomeMenuId INT = 115;
DECLARE @PermissionTruyCap INT = 1;
DECLARE @Link NVARCHAR(200) = N'/ListCar/TroughGroupBoard';
DECLARE @MenuId INT;

SELECT @MenuId = Id FROM dbo.Menu WHERE Link = @Link AND ParentId = @HomeMenuId;

IF @MenuId IS NULL
BEGIN
    DECLARE @FullParent VARCHAR(100);
    SELECT @FullParent = CASE WHEN ISNULL(FullParent, '') = '' THEN CAST(Id AS VARCHAR(20))
                              ELSE FullParent + ',' + CAST(Id AS VARCHAR(20)) END
    FROM dbo.Menu WHERE Id = @HomeMenuId;

    INSERT INTO dbo.Menu (ParentId, Name, Title, MenuCode, Description, Status, CreatedOn, Icon, Link, OrderNo, FullParent)
    VALUES (@HomeMenuId,
            N'Phòng chờ máng',
            N'Phòng chờ máng',
            'TROUGH_GROUP_BOARD',
            N'Theo dõi xe Đã gọi theo nhóm máng 1-2 / 3-4 / 5-6 (chỉ đọc, realtime)',
            0, GETDATE(),
            N'/images/icons/icon-trough-board.svg',
            @Link,
            (SELECT ISNULL(MAX(OrderNo), 0) + 1 FROM dbo.Menu WHERE ParentId = @HomeMenuId),
            @FullParent);

    SET @MenuId = SCOPE_IDENTITY();
END
ELSE
BEGIN
    UPDATE dbo.Menu
    SET Name = N'Phòng chờ máng',
        Title = N'Phòng chờ máng',
        MenuCode = 'TROUGH_GROUP_BOARD',
        Icon = N'/images/icons/icon-trough-board.svg',
        Link = @Link,
        Status = 0
    WHERE Id = @MenuId;
END

IF OBJECT_ID(N'dbo.MenuPermissions', N'U') IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM dbo.MenuPermissions WHERE MenuId = @MenuId AND PermissionId = @PermissionTruyCap)
BEGIN
    INSERT INTO dbo.MenuPermissions (MenuId, PermissionId)
    VALUES (@MenuId, @PermissionTruyCap);
END
ELSE IF OBJECT_ID(N'dbo.MenuPermission', N'U') IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM dbo.MenuPermission WHERE MenuId = @MenuId AND PermissionId = @PermissionTruyCap)
BEGIN
    INSERT INTO dbo.MenuPermission (MenuId, PermissionId)
    VALUES (@MenuId, @PermissionTruyCap);
END

INSERT INTO dbo.RolePermission (RoleId, MenuId, PermissionId)
SELECT DISTINCT rp.RoleId, @MenuId, @PermissionTruyCap
FROM dbo.RolePermission rp
WHERE rp.MenuId IN (SELECT Id FROM dbo.Menu WHERE (Id = @HomeMenuId OR ParentId = @HomeMenuId) AND Id <> @MenuId)
  AND rp.PermissionId = @PermissionTruyCap
  AND NOT EXISTS (SELECT 1 FROM dbo.RolePermission x
                  WHERE x.RoleId = rp.RoleId AND x.MenuId = @MenuId AND x.PermissionId = @PermissionTruyCap);

SELECT * FROM dbo.Menu WHERE Id = @MenuId;
SELECT * FROM dbo.RolePermission WHERE MenuId = @MenuId;

COMMIT TRANSACTION;
