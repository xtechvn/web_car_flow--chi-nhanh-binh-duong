# Chatbot SQL scripts (Cargill Bình Dương)

Deploy **on a copy / staging database first**. Do **not** run against production until verified.

## Isolation / locking

All chatbot read procedures use `WITH (NOLOCK)` on `VehicleInspection`, `Inspection`, `ObdConfig`, and join tables.  
Trade-off: dirty reads possible under concurrent writes — acceptable for Q&A latency. Prefer `READ COMMITTED SNAPSHOT` at DB level if you need consistency without shared locks; do **not** change DB options in these scripts.

## Run order

| # | File | Purpose |
|---|------|---------|
| 00 | `00_helpers_normalize.sql` | Scalar helpers: normalize plate, digits-only phone |
| 01 | `01_sp_chatbot_driver_my_vehicle.sql` | `SP_Chatbot_DriverMyVehicle` |
| 02 | `02_sp_chatbot_driver_queue_position.sql` | `SP_Chatbot_DriverQueuePosition` |
| 03 | `03_sp_chatbot_driver_call_status.sql` | `SP_Chatbot_DriverCallStatus` |
| 04 | `04_sp_chatbot_driver_inspection.sql` | `SP_Chatbot_DriverInspection` |
| 05 | `05_sp_chatbot_info_registration_rules.sql` | `SP_Chatbot_InfoRegistrationRules` |
| 06 | `06_sp_chatbot_troughs_board.sql` | `SP_Chatbot_TroughsBoard` |
| 07 | `07_sp_chatbot_weighing_exceptions.sql` | `SP_Chatbot_WeighingExceptions` |
| 08 | `08_sp_chatbot_inspections_expiring.sql` | `SP_Chatbot_InspectionsExpiring` |
| 09 | `09_sp_chatbot_obd_daily.sql` | `SP_Chatbot_ObdDaily` |
| 10 | `10_role_chatbot_reader.sql` | Read-only DB role + `EXECUTE` grants (placeholder login) |
| 11 | `11_alter_driver_lookup_plate_or_phone.sql` | ALTER helpers + driver SPs: plate **or** phoneLast4 (+ ambiguous) |
| 12 | `12_sp_chatbot_vehicle_weights.sql` | `SP_Chatbot_VehicleWeights` + `ObdNetBatch` (correct OBD net); fix weighing-exceptions OBD sum |
| 13 | `13_alter_driver_open_phone.sql` | Driver my-vehicle returns full `PhoneNumber` (demo Admin) |
| 14 | `14_alter_chatbot_open_unmask.sql` | Admin demo: full plates on AMBIGUOUS; `SP_Chatbot_VehiclePhonesBatch` |
| 15 | `15_sp_chatbot_vehicle_audio.sql` | `SP_Chatbot_VehicleAudio` — scale/trough URLs + history + TROUGH_AUDIO |

**Not in run order:** `PROPOSAL_indexes_REQUIRES_OWNER_APPROVAL.sql` — optional covering indexes on **existing** tables. **Do not run without owner approval.**

**Already deployed earlier chatbot scripts?** Run **`11` → `12` → `13` → `14` → `15`** as needed (idempotent).

Manual SQL cases: `tests/11_driver_lookup_plate_or_phone_cases.sql`, `tests/12_vehicle_weights_golden.sql`.

Example (sqlcmd against a **copy** DB):

```bash
sqlcmd -S <server> -d Cargill_BinhDuong_v2_COPY -i 00_helpers_normalize.sql
sqlcmd -S <server> -d Cargill_BinhDuong_v2_COPY -i 01_sp_chatbot_driver_my_vehicle.sql
# ... through 10
```

All scripts are `CREATE OR ALTER` / idempotent. Parameterized — **no dynamic SQL**.

## Business date

CMS boards pass `@RegisterDateOnline` = today at `AllCode.TIME_RESET` (default 17:55).  
Chatbot SPs take `@Cutoff` the same way and compute `@PrevFloor = DATEADD(MINUTE, -5, DATEADD(DAY, -1, @Cutoff))`, matching existing board SPs.

## Security

`10_role_chatbot_reader.sql` creates role `chatbot_reader` and grants `EXECUTE` only on chatbot procedures.  
Login/password are **placeholders** — set credentials outside the repo (never commit secrets).
