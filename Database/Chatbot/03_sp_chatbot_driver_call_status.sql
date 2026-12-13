-- SP_Chatbot_DriverCallStatus
-- Called to scale / trough, trough number + status + since-when.
-- Isolation: NOLOCK (see README).

SET NOCOUNT ON;
GO

CREATE OR ALTER PROCEDURE dbo.SP_Chatbot_DriverCallStatus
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
    WHERE dbo.fn_Chatbot_NormalizePlate(V.VehicleNumber) = @NormalizedPlate
      AND RIGHT(dbo.fn_Chatbot_DigitsOnly(V.PhoneNumber), 4) = @PhoneLast4
      AND V.RegisterDateOnline >= @PrevFloor
    ORDER BY V.RegisterDateOnline DESC, V.Id DESC;
END
GO
