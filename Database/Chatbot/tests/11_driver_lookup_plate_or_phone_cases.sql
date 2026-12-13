-- =============================================================================
-- Manual / integration cases for driver identity (plate OR phoneLast4)
-- Run on a COPY DB after 00 + 11 (or 00–04). Replace @Cutoff with current TIME_RESET.
-- Does not modify data — SELECT / EXEC only.
-- =============================================================================

SET NOCOUNT ON;

DECLARE @Cutoff DATETIME = DATETIMEFROMPARTS(YEAR(GETDATE()), MONTH(GETDATE()), DAY(GETDATE()), 17, 55, 0, 0);
DECLARE @BusinessDate DATE = CAST(@Cutoff AS DATE);

PRINT N'--- Case A: both plate + phone (current behaviour) ---';
EXEC dbo.SP_Chatbot_DriverMyVehicle
    @NormalizedPlate = N'61C12345',  -- replace with a known plate
    @PhoneLast4 = N'4567',           -- replace with matching last-4
    @Cutoff = @Cutoff,
    @BusinessDate = @BusinessDate,
    @Top = 5;
-- Expect: MatchStatus=found, 1 row with vehicle fields; or empty if no match

PRINT N'--- Case B: plate only ---';
EXEC dbo.SP_Chatbot_DriverMyVehicle
    @NormalizedPlate = N'61C12345',
    @PhoneLast4 = NULL,
    @Cutoff = @Cutoff,
    @BusinessDate = @BusinessDate,
    @Top = 5;
-- Expect: latest registration in business window for that plate

PRINT N'--- Case C: phone4 only, unique ---';
EXEC dbo.SP_Chatbot_DriverMyVehicle
    @NormalizedPlate = NULL,
    @PhoneLast4 = N'4567',
    @Cutoff = @Cutoff,
    @BusinessDate = @BusinessDate,
    @Top = 5;
-- Expect: found if exactly one distinct plate; else ambiguous / empty

PRINT N'--- Case D: phone4 only, ambiguous (seed two plates same last-4 in window) ---';
-- Setup (optional, on copy DB only):
-- UPDATE ... / INSERT test rows so two VehicleNumber share PhoneNumber ending 9999
EXEC dbo.SP_Chatbot_DriverMyVehicle
    @NormalizedPlate = NULL,
    @PhoneLast4 = N'9999',
    @Cutoff = @Cutoff,
    @BusinessDate = @BusinessDate,
    @Top = 20;
-- Expect when >1 plate: MatchStatus=ambiguous, MatchCount, MaskedPlate like 30G***71; no full phone

PRINT N'--- Case E: neither → empty result set (API returns 400 before SP) ---';
EXEC dbo.SP_Chatbot_DriverMyVehicle
    @NormalizedPlate = NULL,
    @PhoneLast4 = NULL,
    @Cutoff = @Cutoff,
    @BusinessDate = @BusinessDate,
    @Top = 5;
-- Expect: no rows

PRINT N'--- Same identity modes on queue / call / inspection ---';
EXEC dbo.SP_Chatbot_DriverQueuePosition @NormalizedPlate = N'61C12345', @PhoneLast4 = NULL, @Cutoff = @Cutoff, @BusinessDate = @BusinessDate;
EXEC dbo.SP_Chatbot_DriverCallStatus    @NormalizedPlate = NULL, @PhoneLast4 = N'4567', @Cutoff = @Cutoff, @BusinessDate = @BusinessDate;
EXEC dbo.SP_Chatbot_DriverInspection    @NormalizedPlate = N'61C12345', @PhoneLast4 = N'4567', @Cutoff = @Cutoff, @BusinessDate = @BusinessDate;

PRINT N'Done. Mask helper check:';
SELECT dbo.fn_Chatbot_MaskPlate(N'30G12371') AS Masked; -- helper still exists; identity now returns full plate
GO
