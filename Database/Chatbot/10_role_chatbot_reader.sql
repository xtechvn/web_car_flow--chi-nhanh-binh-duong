-- Read-only DB role for chatbot API.
-- Grants EXECUTE only on chatbot procedures. NO table SELECT grants.
-- Login/password are PLACEHOLDERS — create credentials outside the repo.
-- Deploy on copy DB first.

SET NOCOUNT ON;
GO

IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = N'chatbot_reader' AND type = N'R')
    CREATE ROLE chatbot_reader AUTHORIZATION dbo;
GO

-- Optional login mapping (placeholder — do not put real passwords in repo):
-- CREATE LOGIN chatbot_api WITH PASSWORD = 'REPLACE_WITH_STRONG_PASSWORD_OUTSIDE_REPO';
-- CREATE USER chatbot_api FOR LOGIN chatbot_api;
-- ALTER ROLE chatbot_reader ADD MEMBER chatbot_api;

GRANT EXECUTE ON dbo.fn_Chatbot_NormalizePlate TO chatbot_reader;
GRANT EXECUTE ON dbo.fn_Chatbot_DigitsOnly TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_DriverMyVehicle TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_DriverQueuePosition TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_DriverCallStatus TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_DriverInspection TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_InfoRegistrationRules TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_TroughsBoard TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_WeighingExceptions TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_InspectionsExpiring TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_ObdDaily TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_VehicleWeights TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_VehicleObdNetBatch TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_VehiclePhonesBatch TO chatbot_reader;
GRANT EXECUTE ON dbo.SP_Chatbot_VehicleAudio TO chatbot_reader;
GO

PRINT N'chatbot_reader role grants applied (EXECUTE only on chatbot objects).';
GO
