-- Audit đổi biển số + phát hiện lệch audio↔biển (PlateAudioGuard)
SET NOCOUNT ON;

IF OBJECT_ID(N'dbo.VehiclePlateChangeLog', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.VehiclePlateChangeLog
    (
        Id BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        VehicleInspectionId INT NOT NULL,
        OldPlate NVARCHAR(50) NULL,
        NewPlate NVARCHAR(50) NULL,
        ChangedAt DATETIME2 NOT NULL CONSTRAINT DF_VehiclePlateChangeLog_ChangedAt DEFAULT (SYSUTCDATETIME()),
        UserId INT NULL,
        UserName NVARCHAR(200) NULL,
        UserDisplayName NVARCHAR(200) NULL,
        Source NVARCHAR(80) NOT NULL,
        OldAudioPath NVARCHAR(500) NULL,
        OldAudioPathMang NVARCHAR(500) NULL,
        ScaleMismatch BIT NOT NULL CONSTRAINT DF_VPCLog_ScaleMismatch DEFAULT (0),
        TroughMismatch BIT NOT NULL CONSTRAINT DF_VPCLog_TroughMismatch DEFAULT (0),
        ClearedScale BIT NOT NULL CONSTRAINT DF_VPCLog_ClearedScale DEFAULT (0),
        ClearedTrough BIT NOT NULL CONSTRAINT DF_VPCLog_ClearedTrough DEFAULT (0),
        QueueScaleOk BIT NULL,
        QueueTroughOk BIT NULL,
        ClientIp NVARCHAR(64) NULL,
        UserAgent NVARCHAR(500) NULL,
        Note NVARCHAR(1000) NULL
    );

    CREATE INDEX IX_VehiclePlateChangeLog_VehicleId_ChangedAt
        ON dbo.VehiclePlateChangeLog (VehicleInspectionId, ChangedAt DESC);

    CREATE INDEX IX_VehiclePlateChangeLog_ChangedAt
        ON dbo.VehiclePlateChangeLog (ChangedAt DESC);

    PRINT N'Created dbo.VehiclePlateChangeLog';
END
ELSE
    PRINT N'Skip: dbo.VehiclePlateChangeLog already exists';
GO

-- Dọn audio máng lệch biển (case 70H06082 / 1000186777)
UPDATE vi
SET AudioPathMang = NULL
FROM dbo.VehicleInspection vi
WHERE vi.AudioPathMang IS NOT NULL
  AND LTRIM(RTRIM(vi.AudioPathMang)) <> N''
  AND vi.VehicleNumber IS NOT NULL
  AND CHARINDEX(
        LOWER(REPLACE(REPLACE(REPLACE(LTRIM(RTRIM(vi.VehicleNumber)), N'-', N''), N' ', N''), N'.', N'')),
        LOWER(vi.AudioPathMang)
      ) = 0;

PRINT N'Cleared mismatched AudioPathMang rows: ' + CAST(@@ROWCOUNT AS nvarchar(20));
GO

UPDATE vi
SET AudioPath = NULL
FROM dbo.VehicleInspection vi
WHERE vi.AudioPath IS NOT NULL
  AND LTRIM(RTRIM(vi.AudioPath)) <> N''
  AND vi.VehicleNumber IS NOT NULL
  AND CHARINDEX(
        LOWER(REPLACE(REPLACE(REPLACE(LTRIM(RTRIM(vi.VehicleNumber)), N'-', N''), N' ', N''), N'.', N'')),
        LOWER(vi.AudioPath)
      ) = 0;

PRINT N'Cleared mismatched AudioPath rows: ' + CAST(@@ROWCOUNT AS nvarchar(20));
GO
