-- SP_Chatbot_DriverMyVehicle
-- Identify vehicle by normalized plate + phone last-4. Generic empty result on miss (no enumeration).
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_DriverMyVehicle
    @NormalizedPlate NVARCHAR(50),
    @PhoneLast4      CHAR(4),
    @Cutoff          DATETIME,
    @BusinessDate    DATE,
    @Top             INT = 50
AS
BEGIN
    SET NOCOUNT ON;

    IF (@Top IS NULL OR @Top < 1) SET @Top = 50;
    IF (@Top > 200) SET @Top = 200;

    DECLARE @PrevFloor DATETIME = DATEADD(MINUTE, -5, DATEADD(DAY, -1, @Cutoff));

    SELECT TOP (@Top)
        V.Id,
        V.RecordNumber,
        V.LoadingOrder,
        V.VehicleNumber,
        V.RegisterDateOnline,
        CAST(@BusinessDate AS DATETIME) AS BusinessDate,
        CASE
            WHEN V.RegisterDateOnline > @Cutoff THEN N'registered_online'
            ELSE N'at_factory'
        END AS ListKind,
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
    WHERE dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber) = @NormalizedPlate
      AND RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @PhoneLast4
      AND V.RegisterDateOnline >= @PrevFloor
    ORDER BY V.RegisterDateOnline DESC, V.Id DESC;
END
GO
