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
