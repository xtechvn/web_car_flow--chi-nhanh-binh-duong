-- SP_Chatbot_InfoRegistrationRules
-- TIME_RESET cut-off, offset, same-plate lock, business date for "now".
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_InfoRegistrationRules
    @CounterResetOffsetMinutes INT = 5,
    @SamePlateLockMinutes      INT = 15
AS
BEGIN
    SET NOCOUNT ON;

    IF (@CounterResetOffsetMinutes IS NULL OR @CounterResetOffsetMinutes < 0)
        SET @CounterResetOffsetMinutes = 5;
    IF (@SamePlateLockMinutes IS NULL OR @SamePlateLockMinutes < 1)
        SET @SamePlateLockMinutes = 15;

    DECLARE @ResetTime DATETIME =
    (
        SELECT TOP (1) UpdateTime
        FROM dbo.AllCode WITH (NOLOCK)
        WHERE Type = N'TIME_RESET'
        ORDER BY Description
    );

    DECLARE @Hour INT = ISNULL(DATEPART(HOUR, @ResetTime), 17);
    DECLARE @Minute INT = ISNULL(DATEPART(MINUTE, @ResetTime), 55);
    DECLARE @Now DATETIME = GETDATE();
    DECLARE @PeriodEnd DATETIME =
        DATEADD(MINUTE, -@CounterResetOffsetMinutes,
            DATETIMEFROMPARTS(YEAR(@Now), MONTH(@Now), DAY(@Now), @Hour, @Minute, 0, 0));

    IF (@Now >= @PeriodEnd)
        SET @PeriodEnd = DATEADD(DAY, 1, @PeriodEnd);

    SELECT
        RIGHT(N'0' + CAST(@Hour AS NVARCHAR(2)), 2) + N':' + RIGHT(N'0' + CAST(@Minute AS NVARCHAR(2)), 2) AS TimeReset,
        @CounterResetOffsetMinutes AS CounterResetOffsetMinutes,
        @SamePlateLockMinutes AS SamePlateLockMinutes,
        @Now AS NowLocal,
        CAST(@PeriodEnd AS DATE) AS BusinessDateForRegistrationNow,
        DATEADD(DAY, -1, @PeriodEnd) AS PeriodStart,
        @PeriodEnd AS PeriodEnd;
END
GO
