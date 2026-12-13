-- Gán icon cho menu Thông báo an toàn
UPDATE dbo.Menu
SET Icon = N'/images/icons/icon-safety-notice.svg'
WHERE Link = N'/Home/SafetyNotice'
   OR Name LIKE N'%Thông báo an toàn%';

SELECT Id, Name, Link, Icon FROM dbo.Menu
WHERE Link = N'/Home/SafetyNotice' OR Name LIKE N'%Thông báo an toàn%';
