-- Chatbot helpers: plate / phone normalize (idempotent)
-- Deploy on copy DB first. No dynamic SQL.

SET NOCOUNT ON;
GO

CREATE OR ALTER FUNCTION dbo.fn_Chatbot_NormalizePlate(@Plate NVARCHAR(50))
RETURNS NVARCHAR(50)
WITH SCHEMABINDING
AS
BEGIN
    DECLARE @s NVARCHAR(50) = UPPER(LTRIM(RTRIM(ISNULL(@Plate, N''))));
    DECLARE @i INT = 1, @n INT = LEN(@s), @ch NCHAR(1), @out NVARCHAR(50) = N'';
    WHILE @i <= @n
    BEGIN
        SET @ch = SUBSTRING(@s, @i, 1);
        IF (@ch LIKE N'[A-Z0-9]')
            SET @out = @out + @ch;
        SET @i += 1;
    END
    RETURN @out;
END
GO

CREATE OR ALTER FUNCTION dbo.fn_Chatbot_DigitsOnly(@Value NVARCHAR(50))
RETURNS NVARCHAR(50)
WITH SCHEMABINDING
AS
BEGIN
    DECLARE @s NVARCHAR(50) = ISNULL(@Value, N'');
    DECLARE @i INT = 1, @n INT = LEN(@s), @ch NCHAR(1), @out NVARCHAR(50) = N'';
    WHILE @i <= @n
    BEGIN
        SET @ch = SUBSTRING(@s, @i, 1);
        IF (@ch LIKE N'[0-9]')
            SET @out = @out + @ch;
        SET @i += 1;
    END
    RETURN @out;
END
GO

-- Mask plate for ambiguous phone-only lookups (e.g. 30G12371 → 30G***71)
CREATE OR ALTER FUNCTION dbo.fn_Chatbot_MaskPlate(@Plate NVARCHAR(50))
RETURNS NVARCHAR(50)
WITH SCHEMABINDING
AS
BEGIN
    DECLARE @n NVARCHAR(50) = dbo.fn_Chatbot_NormalizePlate(@Plate);
    DECLARE @len INT = LEN(@n);
    IF (@len = 0) RETURN N'***';
    IF (@len <= 5) RETURN LEFT(@n, 1) + N'***' + RIGHT(@n, 1);
    RETURN LEFT(@n, 3) + N'***' + RIGHT(@n, 2);
END
GO

-- Resolve driver identity: plate | phone4 | both → found / ambiguous rows (empty = not found).
-- Rows: MatchStatus, MatchCount, MaskedPlate, TargetId
CREATE OR ALTER FUNCTION dbo.fn_Chatbot_DriverResolveIdentity(
    @NormalizedPlate NVARCHAR(50),
    @PhoneLast4      NVARCHAR(4),
    @Cutoff          DATETIME
)
RETURNS @Result TABLE (
    MatchStatus NVARCHAR(20) NOT NULL,
    MatchCount  INT NOT NULL,
    MaskedPlate NVARCHAR(50) NULL,
    TargetId    INT NULL
)
AS
BEGIN
    DECLARE @PrevFloor DATETIME = DATEADD(MINUTE, -5, DATEADD(DAY, -1, @Cutoff));
    DECLARE @Plate NVARCHAR(50) = dbo.fn_Chatbot_NormalizePlate(@NormalizedPlate);
    DECLARE @Phone NVARCHAR(4) = NULLIF(LEFT(dbo.fn_Chatbot_DigitsOnly(ISNULL(@PhoneLast4, N'')), 4), N'');
    IF (@Phone IS NOT NULL AND LEN(@Phone) <> 4) SET @Phone = NULL;

    DECLARE @HasPlate BIT = CASE WHEN @Plate <> N'' THEN 1 ELSE 0 END;
    DECLARE @HasPhone BIT = CASE WHEN @Phone IS NOT NULL THEN 1 ELSE 0 END;
    IF (@HasPlate = 0 AND @HasPhone = 0) RETURN;

    DECLARE @MatchCount INT = 0;
    DECLARE @TargetId INT = NULL;

    IF (@HasPlate = 1)
    BEGIN
        SELECT TOP (1) @TargetId = V.Id
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        WHERE dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber) = @Plate
          AND V.RegisterDateOnline >= @PrevFloor
          AND (@HasPhone = 0 OR RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @Phone)
        ORDER BY V.RegisterDateOnline DESC, V.Id DESC;

        IF (@TargetId IS NOT NULL)
            INSERT INTO @Result (MatchStatus, MatchCount, MaskedPlate, TargetId)
            VALUES (N'found', 1, NULL, @TargetId);
        RETURN;
    END

    -- phone-only: business window first
    DECLARE @Plates TABLE (NormPlate NVARCHAR(50) NOT NULL PRIMARY KEY);

    INSERT INTO @Plates (NormPlate)
    SELECT DISTINCT dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber)
    FROM dbo.VehicleInspection AS V WITH (NOLOCK)
    WHERE RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @Phone
      AND V.RegisterDateOnline >= @PrevFloor;

    SELECT @MatchCount = COUNT(*) FROM @Plates;

    IF (@MatchCount > 1)
    BEGIN
        INSERT INTO @Result (MatchStatus, MatchCount, MaskedPlate, TargetId)
        SELECT N'ambiguous', @MatchCount, dbo.fn_Chatbot_MaskPlate(NormPlate), NULL
        FROM @Plates;
        RETURN;
    END

    IF (@MatchCount = 1)
    BEGIN
        SELECT TOP (1) @TargetId = V.Id
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        WHERE RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @Phone
          AND V.RegisterDateOnline >= @PrevFloor
        ORDER BY V.RegisterDateOnline DESC, V.Id DESC;

        IF (@TargetId IS NOT NULL)
            INSERT INTO @Result (MatchStatus, MatchCount, MaskedPlate, TargetId)
            VALUES (N'found', 1, NULL, @TargetId);
        RETURN;
    END

    -- fallback: recent active (last 7d, not completed)
    DELETE FROM @Plates;
    INSERT INTO @Plates (NormPlate)
    SELECT DISTINCT dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber)
    FROM dbo.VehicleInspection AS V WITH (NOLOCK)
    WHERE RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @Phone
      AND V.RegisterDateOnline >= DATEADD(DAY, -7, @PrevFloor)
      AND V.VehicleWeighingTimeComplete IS NULL;

    SELECT @MatchCount = COUNT(*) FROM @Plates;

    IF (@MatchCount > 1)
    BEGIN
        INSERT INTO @Result (MatchStatus, MatchCount, MaskedPlate, TargetId)
        SELECT N'ambiguous', @MatchCount, dbo.fn_Chatbot_MaskPlate(NormPlate), NULL
        FROM @Plates;
        RETURN;
    END

    SELECT TOP (1) @TargetId = V.Id
    FROM dbo.VehicleInspection AS V WITH (NOLOCK)
    WHERE RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @Phone
    ORDER BY
        CASE WHEN V.VehicleWeighingTimeComplete IS NULL THEN 0 ELSE 1 END,
        V.RegisterDateOnline DESC,
        V.Id DESC;

    IF (@TargetId IS NOT NULL)
        INSERT INTO @Result (MatchStatus, MatchCount, MaskedPlate, TargetId)
        VALUES (N'found', 1, NULL, @TargetId);

    RETURN;
END
GO
