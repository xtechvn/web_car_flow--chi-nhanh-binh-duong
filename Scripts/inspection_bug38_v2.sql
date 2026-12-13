-- #38 v2: bổ sung Số khung + Hạn ĐK của rơ mooc (khớp ảnh mẫu)
SET NOCOUNT ON;

IF COL_LENGTH(N'dbo.Inspection', N'TrailerChassisNumber') IS NULL
    ALTER TABLE dbo.Inspection ADD TrailerChassisNumber NVARCHAR(20) NULL;
IF COL_LENGTH(N'dbo.Inspection', N'TrailerExpirationDate') IS NULL
    ALTER TABLE dbo.Inspection ADD TrailerExpirationDate DATETIME NULL;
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
    @TrailerChassisNumber NVARCHAR(20) = NULL,
    @TrailerExpirationDate DATETIME = NULL,
    @Identity INT OUT
)
AS
BEGIN
    INSERT INTO Inspection
    (
        VehicleNumber, ExpirationDate, VehicleWeight, InspectionDate, VehicleWeightMax,
        ChassisNumber, TrailerNumber, TrailerWeight, KlccWeight,
        TrailerChassisNumber, TrailerExpirationDate
    )
    VALUES
    (
        @VehicleNumber, @ExpirationDate, @VehicleWeight, @InspectionDate, @VehicleWeightMax,
        @ChassisNumber, @TrailerNumber, ISNULL(@TrailerWeight, 0), @KlccWeight,
        @TrailerChassisNumber, @TrailerExpirationDate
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
    @TrailerChassisNumber NVARCHAR(20) = NULL,
    @TrailerExpirationDate DATETIME = NULL,
    @Identity INT OUT
)
AS
BEGIN
    UPDATE Inspection SET
        VehicleNumber = ISNULL(@VehicleNumber, VehicleNumber),
        ExpirationDate = ISNULL(@ExpirationDate, ExpirationDate),
        VehicleWeight = ISNULL(@VehicleWeight, VehicleWeight),
        InspectionDate = ISNULL(@InspectionDate, InspectionDate),
        VehicleWeightMax = ISNULL(@VehicleWeightMax, VehicleWeightMax),
        ChassisNumber = ISNULL(@ChassisNumber, ChassisNumber),
        TrailerNumber = ISNULL(@TrailerNumber, TrailerNumber),
        TrailerWeight = ISNULL(@TrailerWeight, TrailerWeight),
        KlccWeight = ISNULL(@KlccWeight, KlccWeight),
        TrailerChassisNumber = ISNULL(@TrailerChassisNumber, TrailerChassisNumber),
        TrailerExpirationDate = ISNULL(@TrailerExpirationDate, TrailerExpirationDate)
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
        V.[TrailerChassisNumber],
        V.[TrailerExpirationDate],
        CASE
            WHEN V.ExpirationDate IS NULL THEN N'Hết hạn'
            WHEN CAST(V.ExpirationDate AS DATE) < CAST(GETDATE() AS DATE) THEN N'Hết hạn'
            WHEN DATEDIFF(DAY, CAST(GETDATE() AS DATE), CAST(V.ExpirationDate AS DATE)) <= 7 THEN N'Sắp hết hạn'
            ELSE N'Còn hạn'
        END AS TrangThai
    FROM Inspection V
    WHERE
        (@VehicleNumber IS NULL OR V.VehicleNumber LIKE N'%' + @VehicleNumber + '%')
        AND
        (
            @Type IS NULL
            OR (@Type = 1 AND V.ExpirationDate IS NOT NULL AND CAST(V.ExpirationDate AS DATE) >= CAST(GETDATE() AS DATE))
            OR (@Type = 2 AND (V.ExpirationDate IS NULL OR CAST(V.ExpirationDate AS DATE) < CAST(GETDATE() AS DATE)))
            OR (@Type = 3 AND V.ExpirationDate IS NOT NULL
                         AND CAST(V.ExpirationDate AS DATE) >= CAST(GETDATE() AS DATE)
                         AND DATEDIFF(DAY, CAST(GETDATE() AS DATE), CAST(V.ExpirationDate AS DATE)) <= 7)
        );
END
GO

PRINT N'inspection_bug38_v2 applied';
GO
