UPDATE dbo.Menu
SET Name = N'Danh sách xe đã gọi vào máng',
    Title = N'Danh sách xe đã gọi vào máng',
    Description = N'Theo dõi xe Đã gọi theo nhóm máng 1-2 / 3-4 / 5-6 (chỉ đọc, realtime)'
WHERE Id = 136;

SELECT Id, Name, Title, Link, MenuCode FROM dbo.Menu WHERE Id = 136;
SELECT COUNT(*) AS RolePermCount FROM dbo.RolePermission WHERE MenuId = 136;
SELECT COUNT(*) AS MenuPermCount FROM dbo.MenuPermissions WHERE MenuId = 136;
