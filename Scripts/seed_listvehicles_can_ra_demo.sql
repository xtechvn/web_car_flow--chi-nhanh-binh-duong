-- =============================================================================
-- Seed data test cho /ListCar/ListVehicles (Cân ra)
-- Điều kiện SP_GetListVehicleListVehicles (theo JS hiện tại):
--   VehicleStatus = 0, VehicleWeighingType = 0, LoadingStatus = 0,
--   VehicleWeighedstatus = 0, VehicleTroughStatus = 0 (Hoàn thành máng),
--   RegisterDateOnline BETWEEN @PrevDateTime AND TIME_RESET (hôm nay),
--   Chưa xử lý: VehicleWeighingStatus IS NULL hoặc <> 0
--   Đã xử lý  : VehicleWeighingStatus = 0 (Đã cân ra)
-- Chạy lại được (xóa + insert theo biển TESTCANRA* / 51A-61* / 51A-62*).
-- =============================================================================
SET NOCOUNT ON;
SET XACT_ABORT ON;

IF OBJECT_ID(N'dbo.fn_GetObdBusinessDate', N'FN') IS NULL
BEGIN
    RAISERROR(N'Chạy Scripts/obd_config.sql trước (thiếu fn_GetObdBusinessDate).', 16, 1);
    RETURN;
END

BEGIN TRAN;

DECLARE @Cutoff DATETIME =
    CAST(CAST(GETDATE() AS DATE) AS DATETIME)
    + ISNULL(
        (SELECT TOP 1 CAST(CONVERT(varchar(5), UpdateTime, 108) AS DATETIME)
         FROM dbo.AllCode WHERE [Type] = 'TIME_RESET' AND UpdateTime IS NOT NULL ORDER BY OrderNo, Id),
        CAST('17:55' AS DATETIME)
      );

-- Tính PrevDateTime giống SP_GetListVehicleListVehicles
DECLARE @PrevDateTime DATETIME =
(
    SELECT TOP 1 RegisterDateOnline
    FROM dbo.VehicleInspection
    WHERE RegisterDateOnline > DATEADD(MINUTE, -5, DATEADD(DAY, -1, @Cutoff))
      AND RecordNumber = 1
    ORDER BY RecordNumber ASC
);
IF @PrevDateTime IS NULL
BEGIN
    SET @PrevDateTime =
    (
        SELECT TOP 1 RegisterDateOnline
        FROM dbo.VehicleInspection
        WHERE CAST(RegisterDateOnline AS DATE) = CAST(@Cutoff AS DATE)
          AND VehicleNumber NOT LIKE N'TESTCANRA%'
          AND VehicleNumber NOT LIKE N'51A-61%'
          AND VehicleNumber NOT LIKE N'51A-62%'
        ORDER BY RecordNumber ASC
    );
END
IF @PrevDateTime IS NULL
    SET @PrevDateTime = DATEADD(HOUR, -8, @Cutoff);

-- Đặt RegisterDateOnline TRONG cửa sổ (sau PrevDateTime, trước Cutoff)
DECLARE @WindowStart DATETIME = DATEADD(MINUTE, 5, @PrevDateTime);
IF @WindowStart >= @Cutoff
    SET @WindowStart = DATEADD(MINUTE, -90, @Cutoff);

DECLARE @T1 DATETIME = DATEADD(MINUTE, 5, @WindowStart);
DECLARE @T2 DATETIME = DATEADD(MINUTE, 15, @WindowStart);
DECLARE @T3 DATETIME = DATEADD(MINUTE, 25, @WindowStart);
DECLARE @T4 DATETIME = DATEADD(MINUTE, 35, @WindowStart);

-- Đảm bảo không vượt Cutoff
IF @T4 >= @Cutoff
BEGIN
    SET @T4 = DATEADD(MINUTE, -5, @Cutoff);
    SET @T3 = DATEADD(MINUTE, -15, @Cutoff);
    SET @T2 = DATEADD(MINUTE, -25, @Cutoff);
    SET @T1 = DATEADD(MINUTE, -35, @Cutoff);
END

PRINT N'Cutoff=' + CONVERT(varchar(30), @Cutoff, 120);
PRINT N'PrevDateTime=' + CONVERT(varchar(30), @PrevDateTime, 120);
PRINT N'T1=' + CONVERT(varchar(30), @T1, 120);
PRINT N'T4=' + CONVERT(varchar(30), @T4, 120);

------------------------------------------------------------
-- 0) Xóa seed cũ (kể cả bản 51A-* từ lần chạy trước)
------------------------------------------------------------
DELETE x
FROM dbo.VehicleInspectionObd x
INNER JOIN dbo.VehicleInspection v ON v.Id = x.VehicleInspectionId
WHERE v.VehicleNumber LIKE N'TESTCANRA%'
   OR v.VehicleNumber LIKE N'51A-61%'
   OR v.VehicleNumber LIKE N'51A-62%';

DELETE tw
FROM dbo.TroughWeight tw
INNER JOIN dbo.VehicleInspection v ON v.Id = tw.VehicleInspectionId
WHERE v.VehicleNumber LIKE N'TESTCANRA%'
   OR v.VehicleNumber LIKE N'51A-61%'
   OR v.VehicleNumber LIKE N'51A-62%';

DELETE FROM dbo.Inspection
WHERE VehicleNumber LIKE N'TESTCANRA%'
   OR VehicleNumber LIKE N'51A-61%'
   OR VehicleNumber LIKE N'51A-62%';

DELETE FROM dbo.VehicleInspection
WHERE VehicleNumber LIKE N'TESTCANRA%'
   OR VehicleNumber LIKE N'51A-61%'
   OR VehicleNumber LIKE N'51A-62%';

------------------------------------------------------------
-- 1) Insert 4 xe test
--    01-02: Chưa xử lý (WeighingStatus = 2 Blank)
--    03-04: Đã xử lý (WeighingStatus = 0 Đã cân ra)
-- RecordNumber cao để không ảnh hưởng PrevDateTime fallback
------------------------------------------------------------
INSERT INTO dbo.VehicleInspection
    (RecordNumber, CustomerName, VehicleNumber, RegisterDateOnline, DriverName, LicenseNumber, PhoneNumber,
     VehicleLoad, VehicleStatus, LoadType, VehicleWeighingType, LoadingStatus, VehicleWeighedstatus,
     VehicleTroughStatus, TroughType, VehicleTroughTimeComeIn, VehicleTroughTimeComeOut,
     VehicleWeighingTimeComeIn, VehicleWeighingTimeComeOut,
     VehicleWeightIn, VehicleWeightOut, VehicleWeighingStatus, VehicleWeighingTimeComplete,
     Note, CreatedDate)
VALUES
    -- Chưa xử lý
    (86101, N'TEST KH CANRA 01', N'TESTCANRA01', @T1, N'Tài xế TESTCANRA01', N'seed', N'0900006101',
     N'15000', 0, 1, 0, 0, 0,
     0, 1, DATEADD(MINUTE, -50, @T1), DATEADD(MINUTE, -20, @T1),
     DATEADD(MINUTE, -90, @T1), DATEADD(MINUTE, -70, @T1),
     18500, NULL, 2, NULL,
     N'Seed ListVehicles demo', GETDATE()),
    (86102, N'TEST KH CANRA 02', N'TESTCANRA02', @T2, N'Tài xế TESTCANRA02', N'seed', N'0900006102',
     N'15000', 0, 1, 0, 0, 0,
     0, 1, DATEADD(MINUTE, -50, @T2), DATEADD(MINUTE, -20, @T2),
     DATEADD(MINUTE, -90, @T2), DATEADD(MINUTE, -70, @T2),
     17200, NULL, 2, NULL,
     N'Seed ListVehicles demo', GETDATE()),
    -- Đã xử lý
    (86201, N'TEST KH CANRA 03', N'TESTCANRA03', @T3, N'Tài xế TESTCANRA03', N'seed', N'0900006201',
     N'15000', 0, 1, 0, 0, 0,
     0, 1, DATEADD(MINUTE, -50, @T3), DATEADD(MINUTE, -20, @T3),
     DATEADD(MINUTE, -90, @T3), DATEADD(MINUTE, -70, @T3),
     19000, 24800, 0, DATEADD(MINUTE, 40, @T3),
     N'Seed ListVehicles demo', GETDATE()),
    (86202, N'TEST KH CANRA 04', N'TESTCANRA04', @T4, N'Tài xế TESTCANRA04', N'seed', N'0900006202',
     N'15000', 0, 1, 0, 0, 0,
     0, 1, DATEADD(MINUTE, -50, @T4), DATEADD(MINUTE, -20, @T4),
     DATEADD(MINUTE, -90, @T4), DATEADD(MINUTE, -70, @T4),
     16500, 22100, 0, DATEADD(MINUTE, 35, @T4),
     N'Seed ListVehicles demo', GETDATE());

PRINT N'VehicleInspection inserted=' + CAST(@@ROWCOUNT AS varchar(10));

------------------------------------------------------------
-- 2) VehicleWeightMax trên Inspection (theo biển số)
------------------------------------------------------------
INSERT INTO dbo.Inspection (VehicleNumber, VehicleWeightMax, InspectionDate)
SELECT v.VehicleNumber, CAST(30000 AS DECIMAL(10,2)), GETDATE()
FROM dbo.VehicleInspection v
WHERE v.VehicleNumber LIKE N'TESTCANRA%';

------------------------------------------------------------
-- 3) OBD config + gắn OBD
------------------------------------------------------------
DECLARE @LoadingDate DATE = dbo.fn_GetObdBusinessDate(GETDATE());
DECLARE @Version INT = ISNULL((SELECT MAX([Version]) FROM dbo.ObdConfig WHERE LoadingDate = @LoadingDate), 1);

MERGE dbo.ObdConfig AS t
USING (VALUES
    (CAST(90000021 AS BIGINT), CAST(1450.000 AS DECIMAL(18,3))),
    (90000022, 2300.000),
    (90000023, 1800.000),
    (90000024, 2100.000)
) AS s(Delivery, NetWeight)
ON t.LoadingDate = @LoadingDate AND t.[Version] = @Version AND t.Delivery = s.Delivery
WHEN MATCHED THEN UPDATE SET NetWeight = s.NetWeight
WHEN NOT MATCHED THEN INSERT (Delivery, NetWeight, LoadingDate, [Version], UserCreateID, CreateDate)
VALUES (s.Delivery, s.NetWeight, @LoadingDate, @Version, 0, GETDATE());

;WITH map AS (
    SELECT v.Id AS Vid, o.ObdId, o.Delivery
    FROM dbo.VehicleInspection v
    CROSS APPLY (
        SELECT Delivery FROM (VALUES
            (N'TESTCANRA01', CAST(90000021 AS BIGINT)),
            (N'TESTCANRA01', 90000022),
            (N'TESTCANRA02', 90000023),
            (N'TESTCANRA03', 90000021),
            (N'TESTCANRA03', 90000024),
            (N'TESTCANRA04', 90000022),
            (N'TESTCANRA04', 90000023)
        ) m(Plate, Delivery)
        WHERE m.Plate = v.VehicleNumber
    ) x
    INNER JOIN dbo.ObdConfig o
        ON o.Delivery = x.Delivery AND o.LoadingDate = @LoadingDate AND o.[Version] = @Version
    WHERE v.VehicleNumber LIKE N'TESTCANRA%'
)
INSERT INTO dbo.VehicleInspectionObd (VehicleInspectionId, ObdId, Delivery, UserCreateID, CreateDate)
SELECT m.Vid, m.ObdId, m.Delivery, 0, GETDATE()
FROM map m;

PRINT N'VehicleInspectionObd inserted=' + CAST(@@ROWCOUNT AS varchar(10));

------------------------------------------------------------
-- 4) TroughWeight
------------------------------------------------------------
INSERT INTO dbo.TroughWeight (VehicleInspectionId, TroughType, VehicleTroughWeight, StartDate, CreatedDate)
SELECT v.Id, 1, 5000, GETDATE(), GETDATE()
FROM dbo.VehicleInspection v
WHERE v.VehicleNumber LIKE N'TESTCANRA%';

COMMIT;

------------------------------------------------------------
-- Verify
------------------------------------------------------------
DECLARE @VerifyCutoff DATETIME =
    CAST(CAST(GETDATE() AS DATE) AS DATETIME)
    + ISNULL(
        (SELECT TOP 1 CAST(CONVERT(varchar(5), UpdateTime, 108) AS DATETIME)
         FROM dbo.AllCode WHERE [Type] = 'TIME_RESET' AND UpdateTime IS NOT NULL ORDER BY OrderNo, Id),
        CAST('17:55' AS DATETIME)
      );

SELECT
    v.Id, v.RecordNumber, v.VehicleNumber,
    v.VehicleStatus, v.VehicleTroughStatus, v.VehicleWeighingStatus,
    v.VehicleWeightIn, v.VehicleWeightOut,
    v.RegisterDateOnline,
    CASE WHEN v.VehicleWeighingStatus = 0 THEN N'Da xu ly' ELSE N'Chua xu ly' END AS SectionHint
FROM dbo.VehicleInspection v
WHERE v.VehicleNumber LIKE N'TESTCANRA%'
ORDER BY v.RecordNumber;

SELECT v.VehicleNumber, x.Delivery, c.NetWeight
FROM dbo.VehicleInspectionObd x
INNER JOIN dbo.VehicleInspection v ON v.Id = x.VehicleInspectionId
INNER JOIN dbo.ObdConfig c ON c.ObdId = x.ObdId
WHERE v.VehicleNumber LIKE N'TESTCANRA%'
ORDER BY v.VehicleNumber, x.Delivery;

-- Verify qua temp table (chỉ lấy TESTCANRA*)
CREATE TABLE #sp (
  Id int, RecordNumber int, CustomerName nvarchar(max), VehicleNumber varchar(50),
  RegisterDateOnline datetime, DriverName nvarchar(max), LicenseNumber nvarchar(max), PhoneNumber varchar(50),
  VehicleLoad nvarchar(max), VehicleStatus int, LoadType int,
  VehicleWeighingTimeComeIn datetime, VehicleWeighingTimeComeOut datetime,
  IssueCreateDate datetime, IssueUpdatedDate datetime, VehicleWeighingTimeComplete datetime,
  VehicleTroughWeight decimal(18,2), AudioPath nvarchar(max), VehicleTroughStatus int, LoadingType int,
  VehicleWeighingStatusName nvarchar(max), VehicleTroughStatusName nvarchar(max), TroughTypeName nvarchar(max),
  VehicleWeighingTypeName nvarchar(max), VehicleStatusName nvarchar(max), LoadTypeName nvarchar(max),
  LoadingStatusName nvarchar(max), VehicleWeighedstatusName nvarchar(max),
  VehicleTroughTimeComeOut datetime, VehicleArrivalDate datetime, TroughType int, Note nvarchar(max),
  VehicleWeightIn decimal(18,2), VehicleWeightOut decimal(18,2)
);

INSERT INTO #sp
EXEC dbo.SP_GetListVehicleListVehicles NULL, NULL, 0, NULL, 0, N'0', NULL, NULL, 0, 0, @VerifyCutoff;
SELECT N'ChuaXuLy' AS Sec, VehicleNumber, VehicleWeighingStatusName, VehicleWeightIn, VehicleWeightOut
FROM #sp WHERE VehicleNumber LIKE N'TESTCANRA%';

DELETE FROM #sp;
INSERT INTO #sp
EXEC dbo.SP_GetListVehicleListVehicles NULL, NULL, 0, NULL, 0, N'0', NULL, 0, 0, 0, @VerifyCutoff;
SELECT N'DaXuLy' AS Sec, VehicleNumber, VehicleWeighingStatusName, VehicleWeightIn, VehicleWeightOut
FROM #sp WHERE VehicleNumber LIKE N'TESTCANRA%';

DROP TABLE #sp;
