-- Xóa lịch sử máng (S2) khi xe chọn lại máng đó ở S1
IF OBJECT_ID(N'dbo.SP_DeleteTroughWeightByVehicleAndType', N'P') IS NOT NULL
    DROP PROCEDURE dbo.SP_DeleteTroughWeightByVehicleAndType;
GO
CREATE PROCEDURE dbo.SP_DeleteTroughWeightByVehicleAndType
    @VehicleInspectionId INT,
    @TroughType INT,
    @Identity INT = NULL OUTPUT
AS
BEGIN
    SET NOCOUNT ON;
    DELETE FROM dbo.TroughWeight
    WHERE VehicleInspectionId = @VehicleInspectionId
      AND TroughType = @TroughType;
    SET @Identity = @@ROWCOUNT;
END
GO
