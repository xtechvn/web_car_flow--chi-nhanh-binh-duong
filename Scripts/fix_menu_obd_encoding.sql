-- Sua encoding menu He thong + doi Cau hinh OCB -> OBD. Chay lai duoc.
SET NOCOUNT ON;

DECLARE @HeThong NVARCHAR(100) = N'H' + NCHAR(0x1EC7) + N' th' + NCHAR(0x1ED1) + N'ng'; -- Hệ thống
DECLARE @CauHinhObd NVARCHAR(100) = N'C' + NCHAR(0x1EA5) + N'u h' + NCHAR(0x00EC) + N'nh OBD'; -- Cấu hình OBD

UPDATE dbo.Menu
SET Name = @HeThong,
    Title = CASE WHEN Title IS NULL OR Title LIKE N'%?%' OR Title LIKE N'%H%th%ng%' THEN @HeThong ELSE Title END
WHERE Name LIKE N'%H? th?ng%'
   OR Name LIKE '%H? th?ng%'
   OR Name LIKE N'%H?th?ng%'
   OR MenuCode LIKE N'%H? th?ng%'
   OR MenuCode LIKE '%H? th?ng%';

UPDATE dbo.Menu
SET Title = @HeThong
WHERE (Name = @HeThong OR Id = 115)
  AND (Title IS NULL OR Title LIKE N'%?%' OR Title LIKE N'%H?%');

UPDATE dbo.Menu
SET MenuCode = N'HE_THONG'
WHERE (Name = @HeThong OR Name LIKE N'%H? th?ng%' OR Name LIKE '%H? th?ng%')
  AND (MenuCode LIKE N'%?%' OR MenuCode LIKE '%H?%' OR MenuCode LIKE N'%H? th?ng%');

UPDATE dbo.Menu
SET Name = @CauHinhObd,
    Title = @CauHinhObd
WHERE MenuCode = N'OBD_SETTING'
   OR Link = N'/ObdSetting/Index'
   OR Name LIKE N'%C%u h%nh OCB%'
   OR Name LIKE N'%OCB%';

SELECT Id, ParentId, Name, Title, MenuCode, Link
FROM dbo.Menu
WHERE MenuCode IN (N'HE_THONG', N'OBD_SETTING')
   OR Link = N'/ObdSetting/Index'
   OR Name IN (@HeThong, @CauHinhObd);
GO
