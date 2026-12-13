-- Manual verification after deploying 12_sp_chatbot_vehicle_weights.sql
-- Expected NetWeightKg (owner ad-hoc on real DB):
--   trip 8681 → 5375   (delivery 83748949 v3: 625+4000+750)
--   trip 8570 → 20875  (83729389 15500 + 83733709 5375, v13)
--   trip 8690 → 57702  (23001+15696+19005)

SET NOCOUNT ON;

PRINT N'=== Batch ObdNet ===';
EXEC dbo.SP_Chatbot_VehicleObdNetBatch @Ids = N'8681,8570,8690';

PRINT N'=== Full weights 8681 (expect NetWeightKg=5375) ===';
EXEC dbo.SP_Chatbot_VehicleWeights @VehicleInspectionId = 8681;

PRINT N'=== Full weights 8570 (expect NetWeightKg=20875) ===';
EXEC dbo.SP_Chatbot_VehicleWeights @VehicleInspectionId = 8570;

PRINT N'=== Full weights 8690 (expect NetWeightKg=57702) ===';
EXEC dbo.SP_Chatbot_VehicleWeights @VehicleInspectionId = 8690;

-- Spot-check: linked ObdId is one material line; correct sum uses Delivery+LoadingDate+max(Version)
-- SELECT Delivery, LoadingDate, [Version], COUNT(*) AS LineCount, SUM(NetWeight) AS NetKg
-- FROM ObdConfig WHERE Delivery = 83748949 GROUP BY Delivery, LoadingDate, [Version];
