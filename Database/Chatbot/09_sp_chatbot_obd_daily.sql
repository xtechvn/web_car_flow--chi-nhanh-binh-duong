-- SP_Chatbot_ObdDaily
-- OBD summary for a calendar/business date (count, total net, per ship-to).
-- Result set 1: summary; result set 2: by ShipToParty.
-- Note: ObdConfig PK is ObdId (not Id). LoadingDate uses calendar day
-- (existing SP_GetObdBusinessDate), not TIME_RESET.
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_ObdDaily
    @BusinessDate DATE,
    @Top          INT = 200
AS
BEGIN
    SET NOCOUNT ON;

    IF (@Top IS NULL OR @Top < 1) SET @Top = 200;
    IF (@Top > 500) SET @Top = 500;

    ;WITH DayRows AS (
        SELECT
            O.ObdId,
            O.NetWeight,
            O.ShipToParty,
            O.ShipToPartyName
        FROM dbo.ObdConfig AS O WITH (NOLOCK)
        WHERE CAST(O.LoadingDate AS DATE) = @BusinessDate
    )
    SELECT
        COUNT(*) AS [Count],
        ISNULL(SUM(NetWeight), 0) AS TotalNetWeight
    FROM DayRows;

    SELECT TOP (@Top)
        ISNULL(ShipToParty, N'') AS ShipToParty,
        MAX(ShipToPartyName) AS ShipToPartyName,
        COUNT(*) AS [Count],
        ISNULL(SUM(NetWeight), 0) AS TotalNetWeight
    FROM dbo.ObdConfig AS O WITH (NOLOCK)
    WHERE CAST(O.LoadingDate AS DATE) = @BusinessDate
    GROUP BY ISNULL(ShipToParty, N'')
    ORDER BY TotalNetWeight DESC, ShipToParty;
END
GO
