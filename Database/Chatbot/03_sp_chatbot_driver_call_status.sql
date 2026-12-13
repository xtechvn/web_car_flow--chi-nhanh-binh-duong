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
