-- =============================================================================
-- Seed data test cho /Car/ProcessingIsLoading + cột OBD nhận hàng
-- SP_GetListVehicleProcessingIsLoading (theo JS):
--   VehicleStatus = 0 (đã đến NM)
--   Chưa xử lý: LoadingStatus IS NULL hoặc <> 0
--   Đã xử lý  : LoadingStatus = 0
--   RegisterDateOnline trong cửa sổ TIME_RESET (hoặc Status=0 + ngày hôm nay)
-- Chạy lại được (xóa TESTPROC*).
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
          AND VehicleNumber NOT LIKE N'TESTPROC%'
        ORDER BY RecordNumber ASC
    );
END
IF @PrevDateTime IS NULL
    SET @PrevDateTime = DATEADD(HOUR, -8, @Cutoff);

DECLARE @WindowStart DATETIME = DATEADD(MINUTE, 5, @PrevDateTime);
IF @WindowStart >= @Cutoff
    SET @WindowStart = DATEADD(MINUTE, -90, @Cutoff);

DECLARE @T1 DATETIME = DATEADD(MINUTE, 10, @WindowStart);
DECLARE @T2 DATETIME = DATEADD(MINUTE, 20, @WindowStart);
DECLARE @T3 DATETIME = DATEADD(MINUTE, 30, @WindowStart);
DECLARE @T4 DATETIME = DATEADD(MINUTE, 40, @WindowStart);
IF @T4 >= @Cutoff
BEGIN
    SET @T4 = DATEADD(MINUTE, -5, @Cutoff);
    SET @T3 = DATEADD(MINUTE, -15, @Cutoff);
    SET @T2 = DATEADD(MINUTE, -25, @Cutoff);
    SET @T1 = DATEADD(MINUTE, -35, @Cutoff);
END

PRINT N'Cutoff=' + CONVERT(varchar(30), @Cutoff, 120);
PRINT N'Prev=' + CONVERT(varchar(30), @PrevDateTime, 120);
PRINT N'T1=' + CONVERT(varchar(30), @T1, 120);

-- Xóa seed cũ
DELETE x
FROM dbo.VehicleInspectionObd x
INNER JOIN dbo.VehicleInspection v ON v.Id = x.VehicleInspectionId
WHERE v.VehicleNumber LIKE N'TESTPROC%';

DELETE FROM dbo.Inspection WHERE VehicleNumber LIKE N'TESTPROC%';
DELETE FROM dbo.VehicleInspection WHERE VehicleNumber LIKE N'TESTPROC%';

------------------------------------------------------------
-- 1) Insert xe
--    01-02: Chưa xử lý (LoadingStatus NULL / <> 0)
--    03-04: Đã xử lý (LoadingStatus = 0)
------------------------------------------------------------
INSERT INTO dbo.VehicleInspection
    (RecordNumber, CustomerName, VehicleNumber, RegisterDateOnline, DriverName, LicenseNumber, PhoneNumber,
     VehicleLoad, VehicleStatus, LoadType, LoadingStatus, VehicleArrivalDate,
     VehicleWeighingType, VehicleTroughStatus, VehicleWeighedstatus, VehicleWeighingStatus,
     VehicleLoadTaken, Rank, Note, CreatedDate, ProtectNotes, CSNotes)
VALUES
    -- Chưa xử lý
    (87101, N'TEST KH PROC 01', N'TESTPROC01', @T1, N'Tài xế PROC01', N'KH note 01', N'0901008701',
     N'15000', 0, 1, NULL, DATEADD(MINUTE, -10, @T1),
     NULL, NULL, NULL, NULL,
     NULL, 1, N'Seed ProcessingIsLoading OBD', GETDATE(), N'BV note 01', N'CS note 01'),
    (87102, N'TEST KH PROC 02', N'TESTPROC02', @T2, N'Tài xế PROC02', N'KH note 02', N'0901008702',
     N'18000', 0, 1, 1, DATEADD(MINUTE, -8, @T2),
     NULL, NULL, NULL, NULL,
     NULL, 1, N'Seed ProcessingIsLoading OBD', GETDATE(), N'BV note 02', N'CS note 02'),
    -- Đã xử lý
    (87201, N'TEST KH PROC 03', N'TESTPROC03', @T3, N'Tài xế PROC03', N'KH note 03', N'0901008703',
     N'16000', 0, 1, 0, DATEADD(MINUTE, -6, @T3),
     NULL, NULL, NULL, NULL,
     14500, 1, N'Seed ProcessingIsLoading OBD', GETDATE(), N'BV note 03', N'CS note 03'),
    (87202, N'TEST KH PROC 04', N'TESTPROC04', @T4, N'Tài xế PROC04', N'KH note 04', N'0901008704',
     N'20000', 0, 1, 0, DATEADD(MINUTE, -4, @T4),
     NULL, NULL, NULL, NULL,
     18200, 1, N'Seed ProcessingIsLoading OBD', GETDATE(), N'BV note 04', N'CS note 04');

PRINT N'VehicleInspection inserted=' + CAST(@@ROWCOUNT AS varchar(10));

INSERT INTO dbo.Inspection (VehicleNumber, VehicleWeightMax, InspectionDate, ExpirationDate)
SELECT v.VehicleNumber, CAST(30000 AS DECIMAL(10,2)), GETDATE(), DATEADD(MONTH, 6, GETDATE())
FROM dbo.VehicleInspection v
WHERE v.VehicleNumber LIKE N'TESTPROC%';

------------------------------------------------------------
-- 2) OBD config + gắn
------------------------------------------------------------
DECLARE @LoadingDate DATE = dbo.fn_GetObdBusinessDate(GETDATE());
DECLARE @Version INT = ISNULL((SELECT MAX([Version]) FROM dbo.ObdConfig WHERE LoadingDate = @LoadingDate), 1);

-- Mỗi mã OBD chỉ gắn 1 xe (trong ca) — không dùng chung Delivery giữa các xe test
MERGE dbo.ObdConfig AS t
USING (VALUES
    (CAST(90000031 AS BIGINT), CAST(5200.000 AS DECIMAL(18,3))),
    (90000032, 4800.000),
    (90000033, 6100.000),
    (90000034, 3500.000),
    (90000035, 4200.000),
    (90000036, 3900.000),
    (90000037, 5100.000)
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
            (N'TESTPROC01', CAST(90000031 AS BIGINT)),
            (N'TESTPROC01', 90000032),
            (N'TESTPROC02', 90000033),
            (N'TESTPROC03', 90000034),
            (N'TESTPROC03', 90000035),
            (N'TESTPROC04', 90000036),
            (N'TESTPROC04', 90000037)
        ) m(Plate, Delivery)
        WHERE m.Plate = v.VehicleNumber
    ) x
    INNER JOIN dbo.ObdConfig o
        ON o.Delivery = x.Delivery AND o.LoadingDate = @LoadingDate AND o.[Version] = @Version
    WHERE v.VehicleNumber LIKE N'TESTPROC%'
)
INSERT INTO dbo.VehicleInspectionObd (VehicleInspectionId, ObdId, Delivery, UserCreateID, CreateDate)
SELECT m.Vid, m.ObdId, m.Delivery, 0, GETDATE()
FROM map m;

PRINT N'VehicleInspectionObd inserted=' + CAST(@@ROWCOUNT AS varchar(10));

COMMIT;

------------------------------------------------------------
-- Verify
------------------------------------------------------------
SELECT
    v.Id, v.RecordNumber, v.VehicleNumber, v.VehicleStatus, v.LoadingStatus,
    v.VehicleArrivalDate, v.RegisterDateOnline,
    CASE WHEN v.LoadingStatus = 0 THEN N'Da xu ly' ELSE N'Chua xu ly' END AS SectionHint
FROM dbo.VehicleInspection v
WHERE v.VehicleNumber LIKE N'TESTPROC%'
ORDER BY v.RecordNumber;

SELECT v.VehicleNumber, x.Delivery, c.NetWeight
FROM dbo.VehicleInspectionObd x
INNER JOIN dbo.VehicleInspection v ON v.Id = x.VehicleInspectionId
INNER JOIN dbo.ObdConfig c ON c.ObdId = x.ObdId
WHERE v.VehicleNumber LIKE N'TESTPROC%'
ORDER BY v.VehicleNumber, x.Delivery;

DECLARE @VerifyCutoff DATETIME =
    CAST(CAST(GETDATE() AS DATE) AS DATETIME)
    + ISNULL(
        (SELECT TOP 1 CAST(CONVERT(varchar(5), UpdateTime, 108) AS DATETIME)
         FROM dbo.AllCode WHERE [Type] = 'TIME_RESET' AND UpdateTime IS NOT NULL ORDER BY OrderNo, Id),
        CAST('17:55' AS DATETIME)
      );

-- Chưa xử lý (LoadingStatus NULL filter)
CREATE TABLE #sp (
  Id int, RecordNumber int, CustomerName nvarchar(max), VehicleNumber varchar(50),
  RegisterDateOnline datetime, DriverName nvarchar(max), LicenseNumber nvarchar(max), PhoneNumber varchar(50),
  VehicleWeightMax decimal(18,2), VehicleStatus int, LoadType int,
  VehicleWeighingTimeComeIn datetime, VehicleWeighingTimeComeOut datetime,
  IssueCreateDate datetime, IssueUpdatedDate datetime, VehicleWeighingTimeComplete datetime,
  VehicleTroughWeight decimal(18,2), AudioPath nvarchar(max), VehicleTroughStatus int, LoadingType int,
  VehicleWeighingStatusName nvarchar(max), VehicleTroughStatusName nvarchar(max), TroughTypeName nvarchar(max),
  VehicleWeighingTypeName nvarchar(max), VehicleStatusName nvarchar(max), LoadTypeName nvarchar(max),
  LoadingStatusName nvarchar(max), VehicleWeighedstatusName nvarchar(max), RankName nvarchar(max), LoadingTypeName nvarchar(max),
  ProtectNotes nvarchar(max), InspectionId int, VehicleArrivalDate datetime, CSNotes nvarchar(max),
  VehicleLoadTaken decimal(18,2), TrangThai int
);

INSERT INTO #sp
EXEC dbo.SP_GetListVehicleProcessingIsLoading NULL, NULL, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL, @VerifyCutoff;
SELECT N'ChuaXuLy' AS Sec, VehicleNumber, LoadingStatusName, VehicleWeightMax
FROM #sp WHERE VehicleNumber LIKE N'TESTPROC%';

DELETE FROM #sp;
INSERT INTO #sp
EXEC dbo.SP_GetListVehicleProcessingIsLoading NULL, NULL, 0, NULL, NULL, NULL, NULL, NULL, 0, NULL, @VerifyCutoff;
SELECT N'DaXuLy' AS Sec, VehicleNumber, LoadingStatusName, VehicleLoadTaken
FROM #sp WHERE VehicleNumber LIKE N'TESTPROC%';

DROP TABLE #sp;
