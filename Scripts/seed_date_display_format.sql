-- Format hiển thị ngày toàn hệ thống (Configuration).
-- Description: dd/MM/yyyy = 15/11/2026 | dd/MM/yy = 15/11/26
-- CodeValue: 0 = đủ năm, 1 = 2 số năm

SET NOCOUNT ON;

IF NOT EXISTS (SELECT 1 FROM dbo.AllCode WHERE [Type] = N'DATE_DISPLAY_FORMAT')
BEGIN
    INSERT INTO dbo.AllCode ([Type], CodeValue, Description, OrderNo, CreateDate, Status)
    VALUES (N'DATE_DISPLAY_FORMAT', 0, N'dd/MM/yyyy', 1, GETDATE(), 0);
END

SELECT Id, [Type], CodeValue, Description, OrderNo, Status
FROM dbo.AllCode
WHERE [Type] = N'DATE_DISPLAY_FORMAT';
GO
