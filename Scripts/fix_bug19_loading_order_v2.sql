-- Bug 19 v2: TT Đăng tài = thứ tự đến NM trong đợt (TIME_RESET), bắt đầu từ 1.
-- Xe chưa đến (VehicleArrivalDate NULL) → không có số.
-- Đánh theo VehicleArrivalDate ASC; đã có số vẫn giữ tương đối khi chỉ đổi trạng thái.
SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_AssignVehicleLoadingOrder
    @Id INT
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    IF @Id IS NULL OR @Id <= 0
    BEGIN
        SELECT CAST(NULL AS INT) AS LoadingOrder;
        RETURN;
    END

    BEGIN TRAN;

    DECLARE @arrival DATETIME =
        (SELECT VehicleArrivalDate FROM dbo.VehicleInspection WITH (UPDLOCK, ROWLOCK) WHERE Id = @Id);

    IF @arrival IS NULL
    BEGIN
        -- Chưa đến NM → xóa số nếu lỡ có
        UPDATE dbo.VehicleInspection SET LoadingOrder = NULL WHERE Id = @Id AND LoadingOrder IS NOT NULL;
        COMMIT TRAN;
        SELECT CAST(NULL AS INT) AS LoadingOrder;
        RETURN;
    END

    DECLARE @timeReset TIME =
        (SELECT TOP 1 CAST(UpdateTime AS TIME) FROM dbo.AllCode WHERE [Type] = N'TIME_RESET');
    IF @timeReset IS NULL SET @timeReset = '17:55';

    -- Mốc cắt đợt = TIME_RESET − 5 phút (cùng quy tắc đợt đăng ký)
    DECLARE @cutOnArrivalDay DATETIME =
        DATETIMEFROMPARTS(
            YEAR(@arrival), MONTH(@arrival), DAY(@arrival),
            DATEPART(HOUR, @timeReset), DATEPART(MINUTE, @timeReset), 0, 0);
    SET @cutOnArrivalDay = DATEADD(MINUTE, -5, @cutOnArrivalDay);

    DECLARE @periodStart DATETIME =
        CASE WHEN @arrival >= @cutOnArrivalDay THEN @cutOnArrivalDay
             ELSE DATEADD(DAY, -1, @cutOnArrivalDay) END;
    DECLARE @periodEnd DATETIME = DATEADD(DAY, 1, @periodStart);

    -- Đánh lại 1..n theo giờ đến NM trong đợt
    ;WITH Ranked AS (
        SELECT Id,
               ROW_NUMBER() OVER (ORDER BY VehicleArrivalDate ASC, Id ASC) AS rn
        FROM dbo.VehicleInspection WITH (UPDLOCK, HOLDLOCK)
        WHERE VehicleArrivalDate IS NOT NULL
          AND VehicleArrivalDate >= @periodStart
          AND VehicleArrivalDate < @periodEnd
    )
    UPDATE v
    SET LoadingOrder = r.rn
    FROM dbo.VehicleInspection v
    INNER JOIN Ranked r ON r.Id = v.Id;

    DECLARE @order INT = (SELECT LoadingOrder FROM dbo.VehicleInspection WHERE Id = @Id);

    COMMIT TRAN;
    SELECT @order AS LoadingOrder;
END
GO

-- Re-rank toàn bộ xe đã đến theo từng đợt TIME_RESET (sửa số 22,23… → 1,2,3…)
DECLARE @timeReset TIME =
    (SELECT TOP 1 CAST(UpdateTime AS TIME) FROM dbo.AllCode WHERE [Type] = N'TIME_RESET');
IF @timeReset IS NULL SET @timeReset = '17:55';

;WITH Arrived AS (
    SELECT
        Id,
        VehicleArrivalDate,
        DATEADD(MINUTE, -5,
            DATETIMEFROMPARTS(
                YEAR(VehicleArrivalDate), MONTH(VehicleArrivalDate), DAY(VehicleArrivalDate),
                DATEPART(HOUR, @timeReset), DATEPART(MINUTE, @timeReset), 0, 0)
        ) AS cutSameDay
    FROM dbo.VehicleInspection
    WHERE VehicleArrivalDate IS NOT NULL
),
Bounded AS (
    SELECT
        Id,
        VehicleArrivalDate,
        CASE WHEN VehicleArrivalDate >= cutSameDay THEN cutSameDay
             ELSE DATEADD(DAY, -1, cutSameDay) END AS PeriodStart
    FROM Arrived
),
Ranked AS (
    SELECT
        Id,
        ROW_NUMBER() OVER (
            PARTITION BY PeriodStart
            ORDER BY VehicleArrivalDate ASC, Id ASC
        ) AS rn
    FROM Bounded
)
UPDATE v
SET LoadingOrder = r.rn
FROM dbo.VehicleInspection v
INNER JOIN Ranked r ON r.Id = v.Id;

-- Xe chưa đến NM không có TT Đăng tài
UPDATE dbo.VehicleInspection
SET LoadingOrder = NULL
WHERE VehicleArrivalDate IS NULL
  AND LoadingOrder IS NOT NULL;

PRINT N'fix_bug19_loading_order_v2: re-ranked by arrival within TIME_RESET period';
GO
