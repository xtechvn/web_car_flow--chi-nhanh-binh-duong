-- Gắn quyền "Truy cập" cho menu Cấu hình OBD để hiện checkbox trên /Role
-- Chạy lại được. Bảng đích: MenuPermission (hoặc MenuPermissions nếu schema cũ).

DECLARE @PermissionTruyCap INT = 1;
DECLARE @MenuId INT;

SELECT TOP 1 @MenuId = Id
FROM dbo.Menu
WHERE MenuCode = 'OBD_SETTING'
   OR Link = N'/ObdSetting/Index'
   OR Name LIKE N'%C%u h%nh OBD%'
   OR Name LIKE N'%C%u h%nh OCB%';

IF @MenuId IS NULL
BEGIN
    RAISERROR(N'Không tìm thấy menu Cấu hình OBD / OBD_SETTING.', 16, 1);
    RETURN;
END

IF OBJECT_ID(N'dbo.MenuPermission', N'U') IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM dbo.MenuPermission WHERE MenuId = @MenuId AND PermissionId = @PermissionTruyCap)
    INSERT INTO dbo.MenuPermission (MenuId, PermissionId) VALUES (@MenuId, @PermissionTruyCap);

IF OBJECT_ID(N'dbo.MenuPermissions', N'U') IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM dbo.MenuPermissions WHERE MenuId = @MenuId AND PermissionId = @PermissionTruyCap)
    INSERT INTO dbo.MenuPermissions (MenuId, PermissionId) VALUES (@MenuId, @PermissionTruyCap);

SELECT m.Id, m.Name, m.MenuCode, m.Link, @PermissionTruyCap AS PermissionId
FROM dbo.Menu m
WHERE m.Id = @MenuId;
