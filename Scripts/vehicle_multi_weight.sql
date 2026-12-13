-- =============================================================================
-- B6 ListVehicles: nhiều dòng cân / 1 xe
-- WeightKind: 1 = Net cân đầu ra → SUM → VehicleWeightOut
--             2 = Net cân Repete → SUM → NetWeightRepeat
--             3 = Net cân xe tải → SUM → NetWeightTruck
-- =============================================================================

IF OBJECT_ID(N'dbo.VehicleMultiWeight', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.VehicleMultiWeight
    (
        Id                   BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_VehicleMultiWeight PRIMARY KEY,
        VehicleInspectionId  INT            NOT NULL,
        WeightKind           TINYINT        NOT NULL,
        SkuLine              INT            NOT NULL,
        NetWeightKg          DECIMAL(18,3)  NOT NULL CONSTRAINT DF_VehicleMultiWeight_NetWeightKg DEFAULT (0),
        CreatedBy            INT            NULL,
        CreatedDate          DATETIME       NOT NULL CONSTRAINT DF_VehicleMultiWeight_CreatedDate DEFAULT (GETDATE()),
        UpdatedBy            INT            NULL,
        UpdatedDate          DATETIME       NULL,
        CONSTRAINT FK_VehicleMultiWeight_VI FOREIGN KEY (VehicleInspectionId)
            REFERENCES dbo.VehicleInspection (Id),
        CONSTRAINT CK_VehicleMultiWeight_Kind CHECK (WeightKind IN (1, 2, 3))
    );
    CREATE INDEX IX_VehicleMultiWeight_VI_Kind
        ON dbo.VehicleMultiWeight (VehicleInspectionId, WeightKind)
        INCLUDE (SkuLine, NetWeightKg);
END
GO

CREATE OR ALTER PROCEDURE dbo.SP_GetVehicleMultiWeightByVehicleIds
    @VehicleInspectionIds NVARCHAR(MAX)
AS
BEGIN
    SET NOCOUNT ON;
    SELECT s.Id,
           s.VehicleInspectionId,
           s.WeightKind,
           s.SkuLine AS [LineNo],
           s.NetWeightKg AS Weight,
           s.CreatedDate,
           s.UpdatedDate
    FROM dbo.VehicleMultiWeight s
    INNER JOIN STRING_SPLIT(@VehicleInspectionIds, ',') x ON TRY_CAST(x.[value] AS INT) = s.VehicleInspectionId
    ORDER BY s.VehicleInspectionId, s.WeightKind, s.SkuLine, s.Id;
END
GO

CREATE OR ALTER PROCEDURE dbo.SP_InsertVehicleMultiWeight
    @VehicleInspectionId INT,
    @WeightKind TINYINT,
    @Weight DECIMAL(18,3),
    @CreatedBy INT = NULL
AS
BEGIN
    SET NOCOUNT ON;
    IF @WeightKind NOT IN (1, 2, 3)
    BEGIN
        SELECT CAST(0 AS BIGINT) AS Id, @VehicleInspectionId AS VehicleInspectionId,
               @WeightKind AS WeightKind, 0 AS [LineNo], CAST(0 AS DECIMAL(18,3)) AS Weight,
               CAST(0 AS DECIMAL(18,3)) AS ParentSum;
        RETURN;
    END

    DECLARE @SkuLine INT =
        ISNULL((SELECT MAX(SkuLine) FROM dbo.VehicleMultiWeight
                WHERE VehicleInspectionId = @VehicleInspectionId AND WeightKind = @WeightKind), 0) + 1;

    INSERT INTO dbo.VehicleMultiWeight (VehicleInspectionId, WeightKind, SkuLine, NetWeightKg, CreatedBy, CreatedDate)
    VALUES (@VehicleInspectionId, @WeightKind, @SkuLine, ISNULL(@Weight, 0), @CreatedBy, GETDATE());

    DECLARE @NewId BIGINT = SCOPE_IDENTITY();
    DECLARE @ParentSum DECIMAL(18,3) =
        ISNULL((SELECT SUM(NetWeightKg) FROM dbo.VehicleMultiWeight
                WHERE VehicleInspectionId = @VehicleInspectionId AND WeightKind = @WeightKind), 0);
    IF @WeightKind = 1
        UPDATE dbo.VehicleInspection SET VehicleWeightOut = @ParentSum, UpdatedDate = GETDATE() WHERE Id = @VehicleInspectionId;
    ELSE IF @WeightKind = 2
        UPDATE dbo.VehicleInspection SET NetWeightRepeat = @ParentSum, UpdatedDate = GETDATE() WHERE Id = @VehicleInspectionId;
    ELSE IF @WeightKind = 3
        UPDATE dbo.VehicleInspection SET NetWeightTruck = @ParentSum, UpdatedDate = GETDATE() WHERE Id = @VehicleInspectionId;

    SELECT @NewId AS Id,
           @VehicleInspectionId AS VehicleInspectionId,
           @WeightKind AS WeightKind,
           @SkuLine AS [LineNo],
           ISNULL(@Weight, 0) AS Weight,
           @ParentSum AS ParentSum;
END
GO

CREATE OR ALTER PROCEDURE dbo.SP_UpdateVehicleMultiWeight
    @Id BIGINT,
    @Weight DECIMAL(18,3),
    @UpdatedBy INT = NULL
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @Vid INT, @Kind TINYINT;
    SELECT @Vid = VehicleInspectionId, @Kind = WeightKind FROM dbo.VehicleMultiWeight WHERE Id = @Id;
    IF @Vid IS NULL
    BEGIN
        SELECT 0 AS Result, CAST(0 AS DECIMAL(18,3)) AS ParentSum;
        RETURN;
    END

    UPDATE dbo.VehicleMultiWeight
    SET NetWeightKg = ISNULL(@Weight, 0),
        UpdatedBy = @UpdatedBy,
        UpdatedDate = GETDATE()
    WHERE Id = @Id;

    DECLARE @ParentSum DECIMAL(18,3) =
        ISNULL((SELECT SUM(NetWeightKg) FROM dbo.VehicleMultiWeight
                WHERE VehicleInspectionId = @Vid AND WeightKind = @Kind), 0);
    IF @Kind = 1
        UPDATE dbo.VehicleInspection SET VehicleWeightOut = @ParentSum, UpdatedDate = GETDATE() WHERE Id = @Vid;
    ELSE IF @Kind = 2
        UPDATE dbo.VehicleInspection SET NetWeightRepeat = @ParentSum, UpdatedDate = GETDATE() WHERE Id = @Vid;
    ELSE IF @Kind = 3
        UPDATE dbo.VehicleInspection SET NetWeightTruck = @ParentSum, UpdatedDate = GETDATE() WHERE Id = @Vid;

    SELECT 1 AS Result, @Vid AS VehicleInspectionId, @Kind AS WeightKind, @ParentSum AS ParentSum;
END
GO

CREATE OR ALTER PROCEDURE dbo.SP_DeleteVehicleMultiWeight
    @Id BIGINT
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @Vid INT, @Kind TINYINT;
    SELECT @Vid = VehicleInspectionId, @Kind = WeightKind FROM dbo.VehicleMultiWeight WHERE Id = @Id;
    IF @Vid IS NULL
    BEGIN
        SELECT 0 AS Result, CAST(0 AS DECIMAL(18,3)) AS ParentSum;
        RETURN;
    END

    DELETE FROM dbo.VehicleMultiWeight WHERE Id = @Id;

    ;WITH ordered AS (
        SELECT Id, ROW_NUMBER() OVER (ORDER BY SkuLine, Id) AS rn
        FROM dbo.VehicleMultiWeight WHERE VehicleInspectionId = @Vid AND WeightKind = @Kind
    )
    UPDATE s SET SkuLine = o.rn
    FROM dbo.VehicleMultiWeight s
    INNER JOIN ordered o ON o.Id = s.Id;

    DECLARE @ParentSum DECIMAL(18,3) =
        ISNULL((SELECT SUM(NetWeightKg) FROM dbo.VehicleMultiWeight
                WHERE VehicleInspectionId = @Vid AND WeightKind = @Kind), 0);
    IF @Kind = 1
        UPDATE dbo.VehicleInspection SET VehicleWeightOut = @ParentSum, UpdatedDate = GETDATE() WHERE Id = @Vid;
    ELSE IF @Kind = 2
        UPDATE dbo.VehicleInspection SET NetWeightRepeat = NULLIF(@ParentSum, 0), UpdatedDate = GETDATE() WHERE Id = @Vid;
    ELSE IF @Kind = 3
        UPDATE dbo.VehicleInspection SET NetWeightTruck = NULLIF(@ParentSum, 0), UpdatedDate = GETDATE() WHERE Id = @Vid;

    SELECT 1 AS Result, @Vid AS VehicleInspectionId, @Kind AS WeightKind, @ParentSum AS ParentSum;
END
GO

-- Seed 1 dòng từ giá trị đơn hiện có (chỉ khi chưa có multi-line)
INSERT INTO dbo.VehicleMultiWeight (VehicleInspectionId, WeightKind, SkuLine, NetWeightKg, CreatedDate)
SELECT v.Id, 1, 1, v.VehicleWeightOut, GETDATE()
FROM dbo.VehicleInspection v
WHERE v.VehicleWeightOut IS NOT NULL AND v.VehicleWeightOut > 0
  AND NOT EXISTS (
      SELECT 1 FROM dbo.VehicleMultiWeight m
      WHERE m.VehicleInspectionId = v.Id AND m.WeightKind = 1
  );

INSERT INTO dbo.VehicleMultiWeight (VehicleInspectionId, WeightKind, SkuLine, NetWeightKg, CreatedDate)
SELECT v.Id, 2, 1, v.NetWeightRepeat, GETDATE()
FROM dbo.VehicleInspection v
WHERE v.NetWeightRepeat IS NOT NULL AND v.NetWeightRepeat > 0
  AND NOT EXISTS (
      SELECT 1 FROM dbo.VehicleMultiWeight m
      WHERE m.VehicleInspectionId = v.Id AND m.WeightKind = 2
  );

INSERT INTO dbo.VehicleMultiWeight (VehicleInspectionId, WeightKind, SkuLine, NetWeightKg, CreatedDate)
SELECT v.Id, 3, 1, v.NetWeightTruck, GETDATE()
FROM dbo.VehicleInspection v
WHERE v.NetWeightTruck IS NOT NULL AND v.NetWeightTruck > 0
  AND NOT EXISTS (
      SELECT 1 FROM dbo.VehicleMultiWeight m
      WHERE m.VehicleInspectionId = v.Id AND m.WeightKind = 3
  );
GO
