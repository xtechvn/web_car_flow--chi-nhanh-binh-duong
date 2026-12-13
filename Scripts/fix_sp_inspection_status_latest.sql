-- Fix TT đăng kiểm: JOIN Inspection lấy bản ghi ExpirationDate mới nhất + so sánh theo DATE.
-- Áp dụng cho SP_GetListVehicleInspection / SP_GetListRegisteredVehicle / SP_GetDetailtVehicleInspection
-- (App đã gắn lại TrangThai ở repository; script này đồng bộ phía SQL nếu deploy SP).

/*
Thay LEFT JOIN [Inspection] I ON ... bằng:

OUTER APPLY (
    SELECT TOP (1) I2.ExpirationDate, I2.VehicleWeightMax, I2.Id
    FROM dbo.Inspection I2
    WHERE UPPER(LTRIM(RTRIM(I2.VehicleNumber))) = UPPER(LTRIM(RTRIM(V.VehicleNumber)))
    ORDER BY I2.ExpirationDate DESC, I2.Id DESC
) I

Và CASE TrangThai:

CASE
    WHEN I.ExpirationDate IS NULL THEN 1
    WHEN CAST(I.ExpirationDate AS DATE) < CAST(GETDATE() AS DATE) THEN 4
    WHEN DATEDIFF(DAY, CAST(GETDATE() AS DATE), CAST(I.ExpirationDate AS DATE)) <= 7 THEN 3
    ELSE 2
END AS TrangThai
*/
