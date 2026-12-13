-- =============================================================================
-- PROPOSAL — REQUIRES OWNER APPROVAL
-- =============================================================================
-- Do NOT include this file in the Database/Chatbot 00–10 deploy run order.
-- Do NOT run against production without explicit owner sign-off.
--
-- These CREATE INDEX statements touch EXISTING tables (VehicleInspection,
-- ObdConfig). Per owner rule: never modify existing tables / indexes without
-- approval. This script is a latency proposal only.
--
-- Expected benefit (chatbot SP predicates):
--   • VehicleInspection (RegisterDateOnline, Id) INCLUDE (…)
--       → sargable business-date window scans for driver / queue / board SPs
--   • VehicleInspection (TroughType, RegisterDateOnline) INCLUDE (…)
--       → trough board (TroughType 1–9 in window)
--   • ObdConfig (LoadingDate) INCLUDE (ObdId, NetWeight, ShipTo…)
--       → SP_Chatbot_ObdDaily COUNT/SUM without key lookups
--
-- Pattern: create only if missing. ONLINE = ON where Enterprise edition allows;
-- if ONLINE fails (Standard), recreate without ONLINE. Deploy on a COPY DB
-- first; measure with SET STATISTICS IO / actual plans.
-- =============================================================================

SET NOCOUNT ON;
GO

-- VehicleInspection: business-date window scans (PrevFloor → Cutoff+1d)
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = N'IX_VehicleInspection_RegisterDateOnline_Id'
      AND object_id = OBJECT_ID(N'dbo.VehicleInspection')
)
BEGIN
    CREATE NONCLUSTERED INDEX IX_VehicleInspection_RegisterDateOnline_Id
        ON dbo.VehicleInspection (RegisterDateOnline, Id)
        INCLUDE (VehicleNumber, PhoneNumber, RecordNumber, LoadingOrder,
                 VehicleStatus, LoadingStatus, VehicleWeighingType, VehicleWeighedstatus,
                 TroughType, VehicleTroughStatus, VehicleWeighingStatus, LoadType,
                 VehicleArrivalDate, VehicleWeighingTimeComeIn, TimeCallVehicleTroughTimeComeIn,
                 VehicleTroughTimeComeIn, VehicleTroughTimeComeOut, VehicleWeighingTimeComplete)
        WITH (ONLINE = ON, MAXDOP = 4);
    -- If ONLINE fails (Standard edition): recreate without ONLINE = ON.
    PRINT N'Created IX_VehicleInspection_RegisterDateOnline_Id';
END
ELSE
    PRINT N'Skip: IX_VehicleInspection_RegisterDateOnline_Id exists';
GO

-- Trough occupancy board (TroughType 1–9 in window)
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = N'IX_VehicleInspection_TroughType_RegisterDate'
      AND object_id = OBJECT_ID(N'dbo.VehicleInspection')
)
BEGIN
    CREATE NONCLUSTERED INDEX IX_VehicleInspection_TroughType_RegisterDate
        ON dbo.VehicleInspection (TroughType, RegisterDateOnline)
        INCLUDE (VehicleNumber, RecordNumber, LoadingOrder, VehicleTroughStatus,
                 TimeCallVehicleTroughTimeComeIn, VehicleTroughTimeComeIn, VehicleWeighingTimeComeOut)
        WITH (ONLINE = ON, MAXDOP = 4);
    PRINT N'Created IX_VehicleInspection_TroughType_RegisterDate';
END
ELSE
    PRINT N'Skip: IX_VehicleInspection_TroughType_RegisterDate exists';
GO

-- ObdConfig daily summary by LoadingDate (covering for COUNT/SUM).
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = N'IX_ObdConfig_LoadingDate_NetWeight_ShipTo'
      AND object_id = OBJECT_ID(N'dbo.ObdConfig')
)
BEGIN
    CREATE NONCLUSTERED INDEX IX_ObdConfig_LoadingDate_NetWeight_ShipTo
        ON dbo.ObdConfig (LoadingDate)
        INCLUDE (ObdId, NetWeight, ShipToParty, ShipToPartyName)
        WITH (ONLINE = ON, MAXDOP = 4);
    PRINT N'Created IX_ObdConfig_LoadingDate_NetWeight_ShipTo';
END
ELSE
    PRINT N'Skip: IX_ObdConfig_LoadingDate_NetWeight_ShipTo exists';
GO

PRINT N'PROPOSAL indexes script finished — requires owner approval before production.';
GO
