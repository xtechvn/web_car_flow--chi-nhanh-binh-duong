UPDATE dbo.Menu
SET Name = N'Phòng chờ máng',
    Title = N'Phòng chờ máng',
    Description = N'Theo dõi xe Đã gọi theo nhóm máng 1-2 / 3-4 / 5-6 (chỉ đọc, realtime)',
    Icon = N'/images/icons/icon-trough-board.svg'
WHERE Link = N'/ListCar/TroughGroupBoard' OR MenuCode = N'TROUGH_GROUP_BOARD';

SELECT Id, Name, Title, Icon, Link FROM dbo.Menu
WHERE Link = N'/ListCar/TroughGroupBoard' OR MenuCode = N'TROUGH_GROUP_BOARD';
