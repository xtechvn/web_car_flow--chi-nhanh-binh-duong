-- Bug 22: sau khi gen 8 file audio "số 1"…"số 8", chạy UPDATE Description = URL công khai.
-- Placeholder AllCode TROUGH_AUDIO (CodeValue 1..8) đã seed sẵn.

/*
UPDATE dbo.AllCode SET Description = N'https://be.cargillbinhduong.vn/.../so_1.mp3' WHERE [Type]=N'TROUGH_AUDIO' AND CodeValue=1;
UPDATE dbo.AllCode SET Description = N'https://be.cargillbinhduong.vn/.../so_2.mp3' WHERE [Type]=N'TROUGH_AUDIO' AND CodeValue=2;
UPDATE dbo.AllCode SET Description = N'https://be.cargillbinhduong.vn/.../so_3.mp3' WHERE [Type]=N'TROUGH_AUDIO' AND CodeValue=3;
UPDATE dbo.AllCode SET Description = N'https://be.cargillbinhduong.vn/.../so_4.mp3' WHERE [Type]=N'TROUGH_AUDIO' AND CodeValue=4;
UPDATE dbo.AllCode SET Description = N'https://be.cargillbinhduong.vn/.../so_5.mp3' WHERE [Type]=N'TROUGH_AUDIO' AND CodeValue=5;
UPDATE dbo.AllCode SET Description = N'https://be.cargillbinhduong.vn/.../so_6.mp3' WHERE [Type]=N'TROUGH_AUDIO' AND CodeValue=6;
UPDATE dbo.AllCode SET Description = N'https://be.cargillbinhduong.vn/.../so_7.mp3' WHERE [Type]=N'TROUGH_AUDIO' AND CodeValue=7;
UPDATE dbo.AllCode SET Description = N'https://be.cargillbinhduong.vn/.../so_8.mp3' WHERE [Type]=N'TROUGH_AUDIO' AND CodeValue=8;
*/

SELECT CodeValue, Description FROM dbo.AllCode WHERE [Type] = N'TROUGH_AUDIO' ORDER BY CodeValue;
GO
