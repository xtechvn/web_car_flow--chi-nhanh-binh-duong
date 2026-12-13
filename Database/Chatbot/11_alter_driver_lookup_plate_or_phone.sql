-- =============================================================================
-- 11 — ALTER driver identity: plate OR phoneLast4 (idempotent CREATE OR ALTER)
-- For DBs that already ran 00–10. Greenfield: 00–04 already include this logic.
-- Does NOT touch non-chatbot SPs/tables; adds no indexes.
-- =============================================================================

SET NOCOUNT ON;
GO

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

-- SP_Chatbot_DriverMyVehicle
-- Identity via fn_Chatbot_DriverResolveIdentity (plate | phone4 | both).
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_DriverMyVehicle
    @NormalizedPlate NVARCHAR(50) = NULL,
    @PhoneLast4      NVARCHAR(4)  = NULL,
    @Cutoff          DATETIME,
    @BusinessDate    DATE,
    @Top             INT = 50
AS
BEGIN
    SET NOCOUNT ON;

    IF (@Top IS NULL OR @Top < 1) SET @Top = 50;
    IF (@Top > 200) SET @Top = 200;

    IF EXISTS (
        SELECT 1 FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
        WHERE R.MatchStatus = N'ambiguous')
    BEGIN
        SELECT TOP (@Top)
            R.MatchStatus,
            R.MatchCount,
            R.MaskedPlate,
            CAST(NULL AS INT) AS Id,
            CAST(NULL AS INT) AS RecordNumber,
            CAST(NULL AS INT) AS LoadingOrder,
            CAST(NULL AS NVARCHAR(50)) AS VehicleNumber,
            CAST(NULL AS DATETIME) AS RegisterDateOnline,
            CAST(NULL AS DATETIME) AS BusinessDate,
            CAST(NULL AS NVARCHAR(50)) AS ListKind,
            CAST(NULL AS INT) AS VehicleStatus,
            CAST(NULL AS INT) AS LoadingStatus,
            CAST(NULL AS INT) AS VehicleWeighingType,
            CAST(NULL AS INT) AS VehicleWeighedstatus,
            CAST(NULL AS INT) AS TroughType,
            CAST(NULL AS INT) AS VehicleTroughStatus,
            CAST(NULL AS INT) AS VehicleWeighingStatus,
            CAST(NULL AS DATETIME) AS VehicleArrivalDate,
            CAST(NULL AS DATETIME) AS ProcessingIsLoadingDate,
            CAST(NULL AS DATETIME) AS VehicleWeighingTimeComeIn,
            CAST(NULL AS DATETIME) AS VehicleWeighingTimeComeOut,
            CAST(NULL AS DATETIME) AS TimeCallVehicleTroughTimeComeIn,
            CAST(NULL AS DATETIME) AS VehicleTroughTimeComeIn,
            CAST(NULL AS DATETIME) AS VehicleTroughTimeComeOut,
            CAST(NULL AS DATETIME) AS VehicleWeighingTimeComplete,
            CAST(NULL AS INT) AS LoadType
        FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
        WHERE R.MatchStatus = N'ambiguous'
        ORDER BY R.MaskedPlate;
        RETURN;
    END

    DECLARE @TargetId INT =
        (SELECT TOP (1) R.TargetId
         FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
         WHERE R.MatchStatus = N'found' AND R.TargetId IS NOT NULL);

    IF (@TargetId IS NULL) RETURN;

    SELECT TOP (@Top)
        N'found' AS MatchStatus,
        1 AS MatchCount,
        CAST(NULL AS NVARCHAR(50)) AS MaskedPlate,
        V.Id,
        V.RecordNumber,
        V.LoadingOrder,
        V.VehicleNumber,
        V.RegisterDateOnline,
        CAST(@BusinessDate AS DATETIME) AS BusinessDate,
        CASE WHEN V.RegisterDateOnline > @Cutoff THEN N'registered_online' ELSE N'at_factory' END AS ListKind,
        V.VehicleStatus,
        V.LoadingStatus,
        V.VehicleWeighingType,
        V.VehicleWeighedstatus,
        V.TroughType,
        V.VehicleTroughStatus,
        V.VehicleWeighingStatus,
        V.VehicleArrivalDate,
        V.ProcessingIsLoadingDate,
        V.VehicleWeighingTimeComeIn,
        V.VehicleWeighingTimeComeOut,
        V.TimeCallVehicleTroughTimeComeIn,
        V.VehicleTroughTimeComeIn,
        V.VehicleTroughTimeComeOut,
        V.VehicleWeighingTimeComplete,
        V.LoadType
    FROM dbo.VehicleInspection AS V WITH (NOLOCK)
    WHERE V.Id = @TargetId;
END
GO

-- SP_Chatbot_DriverQueuePosition
-- Identity via fn_Chatbot_DriverResolveIdentity (plate | phone4 | both).
-- estimatedWaitMinutes = vehiclesAhead * avgMinutesPerVehicle; NULL when SampleCount < 3
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_DriverQueuePosition
    @NormalizedPlate NVARCHAR(50) = NULL,
    @PhoneLast4      NVARCHAR(4)  = NULL,
    @Cutoff          DATETIME,
    @BusinessDate    DATE,
    @Top             INT = 50
AS
BEGIN
    SET NOCOUNT ON;

    IF (@Top IS NULL OR @Top < 1) SET @Top = 50;
    IF (@Top > 200) SET @Top = 200;

    DECLARE @PrevFloor DATETIME = DATEADD(MINUTE, -5, DATEADD(DAY, -1, @Cutoff));

    IF EXISTS (
        SELECT 1 FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
        WHERE R.MatchStatus = N'ambiguous')
    BEGIN
        SELECT TOP (@Top)
            R.MatchStatus,
            R.MatchCount,
            R.MaskedPlate,
            CAST(NULL AS INT) AS Id,
            CAST(NULL AS INT) AS VehiclesAhead,
            CAST(NULL AS FLOAT) AS AvgMinutesPerVehicle,
            CAST(NULL AS INT) AS SampleCount,
            CAST(NULL AS INT) AS EstimatedWaitMinutes,
            CAST(NULL AS NVARCHAR(20)) AS CurrentStage,
            CAST(NULL AS NVARCHAR(50)) AS ListKind,
            CAST(NULL AS INT) AS RecordNumber
        FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
        WHERE R.MatchStatus = N'ambiguous'
        ORDER BY R.MaskedPlate;
        RETURN;
    END

    DECLARE @TargetId INT =
        (SELECT TOP (1) R.TargetId
         FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
         WHERE R.MatchStatus = N'found' AND R.TargetId IS NOT NULL);

    IF (@TargetId IS NULL) RETURN;

    ;WITH Target AS (
        SELECT TOP (1)
            V.Id,
            V.RecordNumber,
            V.LoadingOrder,
            V.RegisterDateOnline,
            V.VehicleArrivalDate,
            V.VehicleStatus,
            V.LoadingStatus,
            V.VehicleWeighingType,
            V.VehicleWeighedstatus,
            V.TroughType,
            V.VehicleTroughStatus,
            V.VehicleWeighingStatus,
            V.VehicleWeighingTimeComeIn,
            V.VehicleTroughTimeComeIn,
            V.ProcessingIsLoadingDate,
            V.LoadType,
            CASE WHEN V.RegisterDateOnline > @Cutoff THEN N'registered_online' ELSE N'at_factory' END AS ListKind,
            CASE
                WHEN V.VehicleWeighingStatus IN (0, 1) THEN N'B6'
                WHEN V.TroughType IS NOT NULL
                  OR (V.VehicleTroughStatus IS NOT NULL AND V.VehicleTroughStatus <> 3)
                  OR V.VehicleTroughTimeComeIn IS NOT NULL THEN N'B5'
                WHEN V.VehicleWeighedstatus = 0 THEN N'B4'
                WHEN V.VehicleWeighingType = 0 OR V.VehicleWeighingTimeComeIn IS NOT NULL THEN N'B3'
                WHEN V.LoadingStatus = 0 OR V.LoadType IS NOT NULL OR V.ProcessingIsLoadingDate IS NOT NULL THEN N'B2'
                WHEN V.VehicleStatus IN (0, 2) OR V.VehicleArrivalDate IS NOT NULL THEN N'B1'
                ELSE N'registered'
            END AS CurrentStage
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        WHERE V.Id = @TargetId
    ),
    Peers AS (
        SELECT
            V.Id,
            V.RegisterDateOnline,
            V.VehicleArrivalDate,
            CASE WHEN V.RegisterDateOnline > @Cutoff THEN N'registered_online' ELSE N'at_factory' END AS ListKind,
            CASE
                WHEN V.VehicleWeighingStatus IN (0, 1) THEN N'B6'
                WHEN V.TroughType IS NOT NULL
                  OR (V.VehicleTroughStatus IS NOT NULL AND V.VehicleTroughStatus <> 3)
                  OR V.VehicleTroughTimeComeIn IS NOT NULL THEN N'B5'
                WHEN V.VehicleWeighedstatus = 0 THEN N'B4'
                WHEN V.VehicleWeighingType = 0 OR V.VehicleWeighingTimeComeIn IS NOT NULL THEN N'B3'
                WHEN V.LoadingStatus = 0 OR V.LoadType IS NOT NULL OR V.ProcessingIsLoadingDate IS NOT NULL THEN N'B2'
                WHEN V.VehicleStatus IN (0, 2) OR V.VehicleArrivalDate IS NOT NULL THEN N'B1'
                ELSE N'registered'
            END AS CurrentStage,
            CASE
                WHEN V.VehicleWeighingTimeComplete IS NOT NULL AND V.VehicleArrivalDate IS NOT NULL
                    THEN DATEDIFF(MINUTE, V.VehicleArrivalDate, V.VehicleWeighingTimeComplete)
                WHEN V.VehicleTroughTimeComeOut IS NOT NULL AND V.VehicleArrivalDate IS NOT NULL
                    THEN DATEDIFF(MINUTE, V.VehicleArrivalDate, V.VehicleTroughTimeComeOut)
                ELSE NULL
            END AS DurationMinutes
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        WHERE V.RegisterDateOnline >= @PrevFloor
          AND V.RegisterDateOnline <= DATEADD(DAY, 1, @Cutoff)
    )
    SELECT TOP (@Top)
        N'found' AS MatchStatus,
        1 AS MatchCount,
        CAST(NULL AS NVARCHAR(50)) AS MaskedPlate,
        T.Id,
        (
            SELECT COUNT(*)
            FROM Peers AS P
            WHERE P.CurrentStage = T.CurrentStage
              AND P.ListKind = T.ListKind
              AND P.Id <> T.Id
              AND ISNULL(P.VehicleArrivalDate, P.RegisterDateOnline) < ISNULL(T.VehicleArrivalDate, T.RegisterDateOnline)
        ) AS VehiclesAhead,
        (
            SELECT AVG(CAST(P.DurationMinutes AS FLOAT))
            FROM Peers AS P
            WHERE P.CurrentStage = T.CurrentStage
              AND P.DurationMinutes IS NOT NULL
              AND P.DurationMinutes BETWEEN 1 AND 480
        ) AS AvgMinutesPerVehicle,
        (
            SELECT COUNT(*)
            FROM Peers AS P
            WHERE P.CurrentStage = T.CurrentStage
              AND P.DurationMinutes IS NOT NULL
              AND P.DurationMinutes BETWEEN 1 AND 480
        ) AS SampleCount,
        CASE
            WHEN (
                SELECT COUNT(*)
                FROM Peers AS P
                WHERE P.CurrentStage = T.CurrentStage
                  AND P.DurationMinutes IS NOT NULL
                  AND P.DurationMinutes BETWEEN 1 AND 480
            ) < 3 THEN NULL
            ELSE CAST(ROUND(
                (
                    SELECT COUNT(*)
                    FROM Peers AS P
                    WHERE P.CurrentStage = T.CurrentStage
                      AND P.ListKind = T.ListKind
                      AND P.Id <> T.Id
                      AND ISNULL(P.VehicleArrivalDate, P.RegisterDateOnline) < ISNULL(T.VehicleArrivalDate, T.RegisterDateOnline)
                )
                *
                (
                    SELECT AVG(CAST(P.DurationMinutes AS FLOAT))
                    FROM Peers AS P
                    WHERE P.CurrentStage = T.CurrentStage
                      AND P.DurationMinutes IS NOT NULL
                      AND P.DurationMinutes BETWEEN 1 AND 480
                )
            , 0) AS INT)
        END AS EstimatedWaitMinutes,
        T.CurrentStage,
        T.ListKind,
        ISNULL(T.LoadingOrder, T.RecordNumber) AS RecordNumber
    FROM Target AS T;
END
GO

-- SP_Chatbot_DriverCallStatus
-- Identity via fn_Chatbot_DriverResolveIdentity (plate | phone4 | both).
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_DriverCallStatus
    @NormalizedPlate NVARCHAR(50) = NULL,
    @PhoneLast4      NVARCHAR(4)  = NULL,
    @Cutoff          DATETIME,
    @BusinessDate    DATE,
    @Top             INT = 50
AS
BEGIN
    SET NOCOUNT ON;

    IF (@Top IS NULL OR @Top < 1) SET @Top = 50;
    IF (@Top > 200) SET @Top = 200;

    IF EXISTS (
        SELECT 1 FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
        WHERE R.MatchStatus = N'ambiguous')
    BEGIN
        SELECT TOP (@Top)
            R.MatchStatus,
            R.MatchCount,
            R.MaskedPlate,
            CAST(NULL AS INT) AS Id,
            CAST(NULL AS INT) AS CalledToScale,
            CAST(NULL AS DATETIME) AS CalledToScaleAt,
            CAST(NULL AS INT) AS CalledToTrough,
            CAST(NULL AS DATETIME) AS CalledToTroughAt,
            CAST(NULL AS INT) AS TroughNumber,
            CAST(NULL AS INT) AS TroughStatus,
            CAST(NULL AS NVARCHAR(200)) AS TroughStatusLabelVi,
            CAST(NULL AS DATETIME) AS TroughStatusSince
        FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
        WHERE R.MatchStatus = N'ambiguous'
        ORDER BY R.MaskedPlate;
        RETURN;
    END

    DECLARE @TargetId INT =
        (SELECT TOP (1) R.TargetId
         FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
         WHERE R.MatchStatus = N'found' AND R.TargetId IS NOT NULL);

    IF (@TargetId IS NULL) RETURN;

    SELECT TOP (@Top)
        N'found' AS MatchStatus,
        1 AS MatchCount,
        CAST(NULL AS NVARCHAR(50)) AS MaskedPlate,
        V.Id,
        CASE WHEN V.VehicleWeighingTimeComeIn IS NOT NULL OR V.VehicleWeighingType = 0 THEN 1 ELSE 0 END AS CalledToScale,
        V.VehicleWeighingTimeComeIn AS CalledToScaleAt,
        CASE
            WHEN V.TimeCallVehicleTroughTimeComeIn IS NOT NULL
              OR V.VehicleTroughStatus IN (1, 2, 0)
              OR V.VehicleTroughTimeComeIn IS NOT NULL THEN 1
            ELSE 0
        END AS CalledToTrough,
        ISNULL(V.TimeCallVehicleTroughTimeComeIn, V.VehicleTroughTimeComeIn) AS CalledToTroughAt,
        V.TroughType AS TroughNumber,
        V.VehicleTroughStatus AS TroughStatus,
        ac.Description AS TroughStatusLabelVi,
        COALESCE(V.VehicleTroughTimeComeIn, V.TimeCallVehicleTroughTimeComeIn, V.VehicleWeighingTimeComeOut) AS TroughStatusSince
    FROM dbo.VehicleInspection AS V WITH (NOLOCK)
    LEFT JOIN dbo.AllCode AS ac WITH (NOLOCK)
        ON ac.Type = N'VEHICLETROUGH_STATUS' AND ac.CodeValue = V.VehicleTroughStatus
    WHERE V.Id = @TargetId;
END
GO

-- SP_Chatbot_DriverInspection
-- Identity via fn_Chatbot_DriverResolveIdentity (plate | phone4 | both).
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_DriverInspection
    @NormalizedPlate NVARCHAR(50) = NULL,
    @PhoneLast4      NVARCHAR(4)  = NULL,
    @Cutoff          DATETIME,
    @BusinessDate    DATE,
    @Top             INT = 50
AS
BEGIN
    SET NOCOUNT ON;

    IF (@Top IS NULL OR @Top < 1) SET @Top = 50;
    IF (@Top > 200) SET @Top = 200;

    DECLARE @Today DATE = CAST(GETDATE() AS DATE);

    IF EXISTS (
        SELECT 1 FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
        WHERE R.MatchStatus = N'ambiguous')
    BEGIN
        SELECT TOP (@Top)
            R.MatchStatus,
            R.MatchCount,
            R.MaskedPlate,
            CAST(NULL AS INT) AS Id,
            CAST(NULL AS DATETIME) AS ExpirationDate,
            CAST(NULL AS INT) AS Status
        FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
        WHERE R.MatchStatus = N'ambiguous'
        ORDER BY R.MaskedPlate;
        RETURN;
    END

    DECLARE @TargetId INT =
        (SELECT TOP (1) R.TargetId
         FROM dbo.fn_Chatbot_DriverResolveIdentity(@NormalizedPlate, @PhoneLast4, @Cutoff) AS R
         WHERE R.MatchStatus = N'found' AND R.TargetId IS NOT NULL);

    IF (@TargetId IS NULL) RETURN;

    ;WITH Target AS (
        SELECT TOP (1) V.Id, V.VehicleNumber
        FROM dbo.VehicleInspection AS V WITH (NOLOCK)
        WHERE V.Id = @TargetId
    ),
    LatestInsp AS (
        SELECT TOP (1) I.ExpirationDate
        FROM dbo.Inspection AS I WITH (NOLOCK)
        INNER JOIN Target AS T
            ON dbo.fn_Chatbot_NormalizePlate(I.VehicleNumber) = dbo.fn_Chatbot_NormalizePlate(T.VehicleNumber)
        ORDER BY I.ExpirationDate DESC, I.Id DESC
    )
    SELECT TOP (@Top)
        N'found' AS MatchStatus,
        1 AS MatchCount,
        CAST(NULL AS NVARCHAR(50)) AS MaskedPlate,
        T.Id,
        L.ExpirationDate,
        CASE
            WHEN L.ExpirationDate IS NULL THEN 1
            WHEN CAST(L.ExpirationDate AS DATE) < @Today THEN 4
            WHEN DATEDIFF(DAY, @Today, CAST(L.ExpirationDate AS DATE)) <= 7 THEN 3
            ELSE 2
        END AS Status
    FROM Target AS T
    LEFT JOIN LatestInsp AS L ON 1 = 1;
END
GO

PRINT N'11_alter_driver_lookup_plate_or_phone applied (helpers + SP_Chatbot_Driver*).';
GO
