-- #38: Mở rộng Inspection theo form mới (E/G → J/K tự tính)
SET NOCOUNT ON;

IF COL_LENGTH(N'dbo.Inspection', N'ChassisNumber') IS NULL
    ALTER TABLE dbo.Inspection ADD ChassisNumber NVARCHAR(20) NULL;
IF COL_LENGTH(N'dbo.Inspection', N'TrailerNumber') IS NULL
    ALTER TABLE dbo.Inspection ADD TrailerNumber NVARCHAR(50) NULL;
IF COL_LENGTH(N'dbo.Inspection', N'TrailerWeight') IS NULL
    ALTER TABLE dbo.Inspection ADD TrailerWeight DECIMAL(18,2) NULL;
IF COL_LENGTH(N'dbo.Inspection', N'KlccWeight') IS NULL
    ALTER TABLE dbo.Inspection ADD KlccWeight DECIMAL(18,2) NULL;
GO

-- Backfill: dữ liệu cũ coi VehicleWeight = E (= J khi không có rơ mooc)
UPDATE dbo.Inspection
SET KlccWeight = VehicleWeight
WHERE KlccWeight IS NULL AND VehicleWeight IS NOT NULL;

UPDATE dbo.Inspection
SET TrailerWeight = 0
WHERE TrailerWeight IS NULL;
GO

CREATE OR ALTER PROCEDURE [dbo].[SP_InsertInspection]
(
    @VehicleNumber VARCHAR(50),
    @ExpirationDate DATETIME,
    @VehicleWeight DECIMAL(18,2),
    @InspectionDate DATETIME,
    @VehicleWeightMax DECIMAL(18,2),
    @ChassisNumber NVARCHAR(20) = NULL,
    @TrailerNumber NVARCHAR(50) = NULL,
    @TrailerWeight DECIMAL(18,2) = NULL,
    @KlccWeight DECIMAL(18,2) = NULL,
    @Identity INT OUT
)
AS
BEGIN
    INSERT INTO Inspection
    (
        VehicleNumber,
        ExpirationDate,
        VehicleWeight,
        InspectionDate,
        VehicleWeightMax,
        ChassisNumber,
        TrailerNumber,
        TrailerWeight,
        KlccWeight
    )
    VALUES
    (
        @VehicleNumber,
        @ExpirationDate,
        @VehicleWeight,
        @InspectionDate,
        @VehicleWeightMax,
        @ChassisNumber,
        @TrailerNumber,
        ISNULL(@TrailerWeight, 0),
        @KlccWeight
    );
    SELECT @Identity = SCOPE_IDENTITY();
END
GO

CREATE OR ALTER PROCEDURE [dbo].[SP_UpdateInspection]
(
    @Id INT,
    @VehicleNumber VARCHAR(50) = NULL,
    @ExpirationDate DATETIME = NULL,
    @VehicleWeight DECIMAL(18,2) = NULL,
    @InspectionDate DATETIME = NULL,
    @VehicleWeightMax DECIMAL(18,2) = NULL,
    @ChassisNumber NVARCHAR(20) = NULL,
    @TrailerNumber NVARCHAR(50) = NULL,
    @TrailerWeight DECIMAL(18,2) = NULL,
    @KlccWeight DECIMAL(18,2) = NULL,
    @Identity INT OUT
)
AS
BEGIN
    UPDATE Inspection
    SET
        VehicleNumber = ISNULL(@VehicleNumber, VehicleNumber),
        ExpirationDate = ISNULL(@ExpirationDate, ExpirationDate),
        VehicleWeight = ISNULL(@VehicleWeight, VehicleWeight),
        InspectionDate = ISNULL(@InspectionDate, InspectionDate),
        VehicleWeightMax = ISNULL(@VehicleWeightMax, VehicleWeightMax),
        ChassisNumber = ISNULL(@ChassisNumber, ChassisNumber),
        TrailerNumber = ISNULL(@TrailerNumber, TrailerNumber),
        TrailerWeight = ISNULL(@TrailerWeight, TrailerWeight),
        KlccWeight = ISNULL(@KlccWeight, KlccWeight)
    WHERE Id = @Id;
    SELECT @Identity = @Id;
END
GO

CREATE OR ALTER PROCEDURE [dbo].[SP_GetListInspection]
    @VehicleNumber VARCHAR(50) = NULL,
    @Type INT = NULL
AS
BEGIN
    IF @Type = -1 SET @Type = NULL;
    SELECT
        V.[Id],
        V.[VehicleNumber],
        V.[ExpirationDate],
        V.[VehicleWeight],
        V.[InspectionDate],
        ISNULL(V.VehicleWeightMax, 0) AS VehicleWeightMax,
        V.[ChassisNumber],
        V.[TrailerNumber],
        ISNULL(V.[TrailerWeight], 0) AS TrailerWeight,
        V.[KlccWeight],
        CASE
            WHEN V.ExpirationDate <= GETDATE() THEN N'Hết hạn'
            WHEN V.ExpirationDate > GETDATE()
                 AND DATEDIFF(DAY, GETDATE(), V.ExpirationDate) <= 7 THEN N'Sắp hết hạn'
            WHEN V.ExpirationDate > GETDATE() THEN N'Còn hạn'
        END AS TrangThai
    FROM Inspection V
    WHERE
        (@VehicleNumber IS NULL OR V.VehicleNumber LIKE N'%' + @VehicleNumber + '%')
        AND
        (
            @Type IS NULL
            OR (@Type = 1 AND V.ExpirationDate > GETDATE())
            OR (@Type = 2 AND V.ExpirationDate <= GETDATE())
            OR (@Type = 3 AND V.ExpirationDate > GETDATE()
                         AND DATEDIFF(DAY, GETDATE(), V.ExpirationDate) <= 7)
        );
END
GO

PRINT N'inspection_bug38 applied';
GO
