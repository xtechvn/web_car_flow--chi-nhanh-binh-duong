-- =============================================================================
-- 13 — Driver demo mode (Admin testing): return full PhoneNumber on my-vehicle.
-- Lookup remains plate and/or phoneLast4 (any vehicle). Ambiguous still masks plates only.
-- Chatbot objects only.
-- =============================================================================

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
            CAST(NULL AS NVARCHAR(50)) AS PhoneNumber,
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
        V.PhoneNumber,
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

GRANT EXECUTE ON dbo.SP_Chatbot_DriverMyVehicle TO chatbot_reader;
GO

PRINT N'13_alter_driver_open_phone applied (PhoneNumber on my-vehicle).';
GO
