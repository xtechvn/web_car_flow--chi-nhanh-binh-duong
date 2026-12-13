-- Máng 0 không hợp lệ (dropdown chỉ 1–8 + Hàng xá=9). Chuẩn hóa về NULL.
UPDATE dbo.VehicleInspection
SET TroughType = NULL
WHERE TroughType = 0 OR TroughType < 1 OR TroughType > 9;

-- (Tuỳ chọn) AllCode TROUGH_TYPE nếu có nhầm CodeValue=0
-- DELETE FROM dbo.AllCode WHERE [Type] = N'TROUGH_TYPE' AND CodeValue = 0;
