-- Hệ số nhân trọng lượng đăng kiểm → trọng lượng tối đa.
-- Description lưu số (vd 1.1). Chỉ áp dụng khi thêm mới / cập nhật / import, không tính lại dữ liệu cũ.

SET NOCOUNT ON;

IF NOT EXISTS (SELECT 1 FROM dbo.AllCode WHERE [Type] = N'VEHICLE_WEIGHT_MAX_RATIO')
BEGIN
    INSERT INTO dbo.AllCode ([Type], CodeValue, Description, OrderNo, CreateDate, Status)
    VALUES (N'VEHICLE_WEIGHT_MAX_RATIO', 1, N'1.1', 1, GETDATE(), 0);
END

SELECT Id, [Type], CodeValue, Description, OrderNo, Status
FROM dbo.AllCode
WHERE [Type] = N'VEHICLE_WEIGHT_MAX_RATIO';
GO
