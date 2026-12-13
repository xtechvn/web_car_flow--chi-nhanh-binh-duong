-- =============================================================================
-- #14 OBD: ngày nghiệp vụ = ngày dương lịch, reset lúc 00:00.
-- Sau cutoff ca (TIME_RESET) tối nay vẫn dùng file ban ngày, import đè được.
-- 0h mới sang LoadingDate ngày mới.
-- Chạy trên SQL CMS Bình Dương (một lần).
-- =============================================================================
SET NOCOUNT ON;

ALTER FUNCTION dbo.fn_GetObdBusinessDate (@Now DATETIME)
RETURNS DATE
AS
BEGIN
    RETURN CAST(@Now AS DATE);
END
GO

-- Kiểm tra: phải ra hôm nay, không phải ngày mai dù đang sau cutoff
SELECT
    CAST(GETDATE() AS DATE) AS CalendarDate,
    dbo.fn_GetObdBusinessDate(GETDATE()) AS ObdBusinessDate,
    CASE WHEN dbo.fn_GetObdBusinessDate(GETDATE()) = CAST(GETDATE() AS DATE)
         THEN N'OK' ELSE N'FAIL' END AS CheckResult;
GO
