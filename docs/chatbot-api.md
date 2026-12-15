# Chatbot API Contract (WEB.CMS)

HTTP API cho chatbot LangGraph / MCP tools — **read-only Q&A** luồng xe Cargill Bình Dương (mặc định). Write endpoints vẫn giữ trong code nhưng **tắt** qua `ChatbotApi:WritesEnabled` (default `false`).

**Base path:** `/api/chatbot`  
**Swagger UI:** `/swagger/chatbot` (tắt bằng `ChatbotApi:EnableSwagger=false`)  
**OpenAPI JSON:** `/swagger/chatbot/swagger.json`  
**SQL scripts:** `Database/Chatbot/` (deploy trên DB copy trước)

> Response envelope thống nhất. **Demo Admin (mở hết):** mọi endpoint chatbot trả **SĐT đầy đủ** và **biển đầy đủ**. 409 AMBIGUOUS có `plates[]` (và `maskedPlates[]` cùng giá trị đầy đủ).

---

## 1. Auth & scopes

| Thành phần | Giá trị |
|---|---|
| Header | `X-Api-Key` (`ChatbotApi:HeaderName`) |
| Config | `ChatbotApi` — xem `WEB.CMS/appsettings.Chatbot.example.json` |
| Cookie CMS | **Không** dùng cho `/api/chatbot` (API key only) |

### Browser SSO (staff → Python chatbot UI)

Separate from API keys. Staff already logged into CMS open **Trợ lý Chatbot** → `GET /chatbot/sso` → 302 to the Python app with a short-lived HMAC token.

| | |
|---|---|
| **Route** | `GET /chatbot/sso?next=` (MVC, cookie auth — **not** under `/api/chatbot`) |
| **Auth** | ASP.NET Core cookie (`Net.Security.Cookie`). Anonymous → login challenge (`/Account/RedirectLogin?url=…`) then back |
| **Config** | `Chatbot:BaseUrl` (default `http://127.0.0.1:8000`), `Chatbot:SsoSecret` (≥32 chars; env `Chatbot__SsoSecret`). Empty placeholders only in `appsettings.Chatbot.example.json` |
| **Claims / fields** | `sub` = `ClaimTypes.NameIdentifier` (user Id); `uname` = `ClaimTypes.Name` (login `UserName`); `name` = `User.FullName` when available, else username; `roles` = `Role.Name` list from `IUserRepository.GetUserActiveRoleList` (`UserRole` → `Role`) — cookie only stores numeric RoleIds |
| **Token** | `base64url(payload_json) + "." + base64url(HMAC-SHA256(secret, payload_b64))` — no padding; `exp = iat + 120`; random 128-bit hex `nonce`; payload key order `v,sub,name,uname,roles,iat,exp,nonce` |
| **Misconfig** | Missing/short secret → friendly Vietnamese HTML (no stack trace); warning log **without** the secret |
| **`next`** | Optional relative path starting with `/` and not `//`; otherwise dropped |

Menu: TopBar link **Trợ lý Chatbot** → `/chatbot/sso` (`target=_blank`).

Golden test vector (CMS + Python must match): secret `test-secret-0123456789abcdef0123456789abcdef`, payload  
`{"v":1,"sub":"42","name":"Test User","uname":"test","roles":["ADMIN"],"iat":1765900000,"exp":1765900120,"nonce":"00112233445566778899aabbccddeeff"}`  
→ token `eyJ2IjoxLCJzdWIiOiI0MiIsIm5hbWUiOiJUZXN0IFVzZXIiLCJ1bmFtZSI6InRlc3QiLCJyb2xlcyI6WyJBRE1JTiJdLCJpYXQiOjE3NjU5MDAwMDAsImV4cCI6MTc2NTkwMDEyMCwibm9uY2UiOiIwMDExMjIzMzQ0NTU2Njc3ODg5OWFhYmJjY2RkZWVmZiJ9.MzmWQExOUM_rlqF8u2cZIST6wS1OEc4ErYBIfU2CcNw`

### Permissions (key scope)

| Scope | Được gọi |
|---|---|
| `driver` | Chỉ `driver/*` và `info/*` |
| `read` | Mọi endpoint đọc (gồm driver/info) |
| `write` | Endpoint ghi (hiện unused khi `WritesEnabled=false`); ngầm có `read` |

- Sai/thiếu key → **401**
- Key thiếu scope → **403** `FORBIDDEN`
- `WritesEnabled=false` → write trả **404** `WRITES_DISABLED` và **ẩn khỏi Swagger**

### Config keys

| Key | Ý nghĩa | Default |
|---|---|---|
| `WritesEnabled` | Bật register/status/notes | `false` |
| `CounterResetOffsetMinutes` | Offset STT vs TIME_RESET | `5` |
| `SamePlateLockMinutes` | Khóa biển trùng | `15` |
| `Keys[].Permissions` | `driver` / `read` / `write` | — |
| `Cache.*` | Redis cache-aside + latency budget | xem mục 10 |

### Envelope

```json
{ "success": true, "code": "OK", "message": null, "data": { } }
```

### Structured logging

Mỗi call log: `key`, `endpoint`, `latencyMs`, `rowCount`, `success`, `code` — **không** log PII (biển/SĐT).  
Latency middleware thêm `ChatbotLatency*` (total / cache hit|miss / sql ms) và header `Server-Timing`.

---

## 2. Business date (TIME_RESET)

Khớp CMS boards + FE `RegistrationScheduleService`:

- Đọc `AllCode.TIME_RESET` (mặc định `17:55`)
- `periodEnd = today + TIME_RESET − CounterResetOffsetMinutes`; nếu `now >= periodEnd` → +1 ngày
- `BusinessDate = periodEnd.Date`
- Cửa sổ list: `@Cutoff = calendarDay + TIME_RESET`, `@PrevFloor = Cutoff − 1 day − 5 phút`

---

## 3. Endpoints — DRIVER / INFO (scope `driver` hoặc `read`)

### Driver identity (plate **or** phoneLast4)

Áp dụng cho 4 endpoint: `driver/my-vehicle`, `queue-position`, `call-status`, `inspection`.

| Input | Behaviour |
|---|---|
| `plate` only | Normalize plate; latest registration in business window |
| `phoneLast4` only | Match phones ending with those 4 digits (window first, then recent active). **1 plate** → found; **>1** → `AMBIGUOUS`; **0** → `NOT_FOUND` |
| both | Must match plate **and** phone (previous behaviour) |
| neither | **400** `VALIDATION_ERROR` — `"Cần biển số (plate) hoặc 4 số cuối SĐT (phoneLast4)"` |

**Demo open mode (owner):** plate-only or phoneLast4-only lookups are allowed for Admin testing; driver and staff endpoints return **full** `phoneNumber` and **full** plates.

**Ambiguous (phone-only, multiple plates)** — HTTP **409**, envelope:

```json
{
  "success": false,
  "code": "AMBIGUOUS",
  "message": "Có nhiều xe trùng 4 số cuối SĐT. Vui lòng cung cấp biển số.",
  "data": {
    "matchStatus": "ambiguous",
    "matchCount": 2,
    "plates": ["30G12371", "61C12345"],
    "maskedPlates": ["30G12371", "61C12345"],
    "messageVi": "Có nhiều xe trùng 4 số cuối SĐT. Vui lòng cung cấp biển số."
  }
}
```

Python chatbot: if `code == "AMBIGUOUS"`, ask user for `plate` (optionally show `data.plates`), then retry with plate.

Not found → **404** `{ "code": "NOT_FOUND", "message": "Không tìm thấy xe phù hợp" }`.

### 3.1 `GET /api/chatbot/driver/my-vehicle`

| | |
|---|---|
| **Purpose** | STT, giờ đăng ký, ngày nghiệp vụ, stage B1–B6, list online vs nhà máy |
| **Scope** | driver / read |
| **SP** | `SP_Chatbot_DriverMyVehicle` |

**Query:** `plate` (optional string), `phoneLast4` (optional `\d{4}`) — **at least one required**

**Example**

```http
GET /api/chatbot/driver/my-vehicle?plate=61C-12345
GET /api/chatbot/driver/my-vehicle?phoneLast4=4567
GET /api/chatbot/driver/my-vehicle?plate=61C-12345&phoneLast4=4567
X-Api-Key: <driver-or-read-key>
```

```json
{
  "success": true,
  "code": "OK",
  "data": {
    "queueNumber": 3,
    "registrationTime": "2026-12-13T08:30:00",
    "businessDate": "2026-12-13T00:00:00",
    "currentStage": "B1",
    "currentStageLabelVi": "B1 — Đến nhà máy / bảo vệ",
    "listKind": "at_factory",
    "listKindLabelVi": "Danh sách xe đến nhà máy",
    "vehicleNumber": "61C12345",
    "phoneNumber": "0901234567"
  }
}
```

**Errors:** 400 `VALIDATION_ERROR`, 404 `NOT_FOUND`, 409 `AMBIGUOUS`, 401/403

**Tool description**

```json
{
  "name": "driver_my_vehicle",
  "description_vi": "Tra cứu xe của tài xế bằng biển số và/hoặc 4 số cuối SĐT: STT, giờ đăng ký, ngày nghiệp vụ, giai đoạn B1–B6. Nếu phoneLast4 trùng nhiều xe → AMBIGUOUS (maskedPlates).",
  "description_en": "Look up driver vehicle by plate and/or phone last-4. Ambiguous phone matches return code AMBIGUOUS with maskedPlates.",
  "parameters": {
    "type": "object",
    "properties": {
      "plate": { "type": "string", "description": "License plate (optional if phoneLast4 set)" },
      "phoneLast4": { "type": "string", "pattern": "^\\d{4}$", "description": "Last 4 phone digits (optional if plate set)" }
    },
    "anyOf": [
      { "required": ["plate"] },
      { "required": ["phoneLast4"] }
    ]
  }
}
```

---

### 3.2 `GET /api/chatbot/driver/queue-position`

| | |
|---|---|
| **Purpose** | Số xe phía trước cùng stage/list + ước lượng chờ |
| **Scope** | driver / read |
| **SP** | `SP_Chatbot_DriverQueuePosition` |

**Estimate formula:**  
`estimatedWaitMinutes = vehiclesAhead × avgMinutesPerVehicleToday`  
`avgMinutesPerVehicleToday = AVG(duration minutes)` của xe cùng stage trong cửa sổ ngày (proxy: arrival → trough out / weigh complete, 1–480 phút).  
Trả `null` khi `sampleCount < 3`.

**Example `data`**

```json
{
  "queueNumber": 7,
  "currentStage": "B3",
  "currentStageLabelVi": "B3 — Gọi vào cân",
  "listKind": "at_factory",
  "vehiclesAhead": 4,
  "estimatedWaitMinutes": null,
  "avgMinutesPerVehicleToday": 12,
  "sampleCount": 2,
  "estimateFormula": "estimatedWaitMinutes = vehiclesAhead * avgMinutesPerVehicleToday; ..."
}
```

**Tool** — same identity as §3 (plate and/or phoneLast4; may return `AMBIGUOUS`).

```json
{
  "name": "driver_queue_position",
  "description_vi": "Vị trí xếp hàng: số xe phía trước và ước lượng phút chờ (null nếu chưa đủ mẫu). Nhận diện: plate và/hoặc phoneLast4.",
  "description_en": "Queue position: vehicles ahead and estimated wait minutes (null if insufficient samples). Identity: plate and/or phoneLast4.",
  "parameters": {
    "type": "object",
    "properties": {
      "plate": { "type": "string" },
      "phoneLast4": { "type": "string", "pattern": "^\\d{4}$" }
    },
    "anyOf": [{ "required": ["plate"] }, { "required": ["phoneLast4"] }]
  }
}
```

---

### 3.3 `GET /api/chatbot/driver/call-status`

| | |
|---|---|
| **Purpose** | Đã gọi cân / máng chưa, số máng, trạng thái máng, timestamps |
| **Scope** | driver / read |
| **SP** | `SP_Chatbot_DriverCallStatus` |

**Tool:** `driver_call_status` — same plate and/or phoneLast4 identity (§3); may return `AMBIGUOUS`.

---

### 3.4 `GET /api/chatbot/driver/inspection`

| | |
|---|---|
| **Purpose** | Hạn đăng kiểm + status 1–4 |
| **Scope** | driver / read |
| **SP** | `SP_Chatbot_DriverInspection` |

Status: `1` chưa có · `2` còn hạn · `3` sắp hết (≤7 ngày) · `4` hết hạn (khớp `InspectionRepository.ResolveInspectionStatusCode`).

**Tool:** `driver_inspection` — same identity params.

---

### 3.5 `GET /api/chatbot/info/registration-rules`

| | |
|---|---|
| **Purpose** | TIME_RESET, offset, rule 15 phút trùng biển, business date nếu đăng ký ngay bây giờ |
| **Scope** | driver / read |
| **SP** | `SP_Chatbot_InfoRegistrationRules` |

**Example `data`**

```json
{
  "timeReset": "17:55",
  "counterResetOffsetMinutes": 5,
  "samePlateLockMinutes": 15,
  "now": "2026-12-13T10:00:00",
  "businessDateForRegistrationNow": "2026-12-13T00:00:00",
  "periodStart": "2026-12-12T17:50:00",
  "periodEnd": "2026-12-13T17:50:00",
  "explanationVi": "...",
  "explanationEn": "..."
}
```

**Tool**

```json
{
  "name": "info_registration_rules",
  "description_vi": "Quy tắc đăng ký: giờ cắt TIME_RESET, offset reset STT, khóa biển 15 phút, ngày nghiệp vụ hiện tại.",
  "description_en": "Registration rules: TIME_RESET cut-off, STT reset offset, 15-minute same-plate lock, current business date.",
  "parameters": { "type": "object", "properties": {}, "required": [] }
}
```

---

## 4. Endpoints — STAFF READ (scope `read`)

### 4.1 `GET /api/chatbot/troughs/board`

| | |
|---|---|
| **Purpose** | Máng 1–9: xe hiện tại (biển, STT), trạng thái, since-when |
| **Scope** | read |
| **SP** | `SP_Chatbot_TroughsBoard` |

**Tool:** `troughs_board` — no parameters.

---

### 4.2 `GET /api/chatbot/weighing/exceptions?date=`

| | |
|---|---|
| **Purpose** | Xe có duyệt cân "Thiếu hàng" / "PM REVIEWED" hoặc quá tải đăng kiểm (`CheckLoadWeight < 0`) |
| **Scope** | read |
| **SP** | `SP_Chatbot_WeighingExceptions` |
| **Query** | `date` (business/calendar date for window; default today) |

Công thức duyệt cân khớp `CartoFactoryModel.WeightApproveStatus`.

**Tool:** `weighing_exceptions` — `{ "date": { "type": "string", "format": "date" } }`

---

### 4.3 `GET /api/chatbot/inspections/expiring?days=7`

| | |
|---|---|
| **Purpose** | Xe cửa sổ ngày nghiệp vụ hiện tại có đăng kiểm sắp hết / hết hạn |
| **Scope** | read |
| **SP** | `SP_Chatbot_InspectionsExpiring` |

**Tool:** `inspections_expiring` — `{ "days": { "type": "integer", "default": 7, "minimum": 1, "maximum": 90 } }`

---

### 4.4 `GET /api/chatbot/obd/daily?date=`

| | |
|---|---|
| **Purpose** | Tổng hợp OBD theo ngày (count, Σ net weight, theo ship-to) |
| **Scope** | read |
| **SP** | `SP_Chatbot_ObdDaily` |
| **Note** | `ObdConfig.LoadingDate` dùng **calendar day** (như `SP_GetObdBusinessDate`), không phải TIME_RESET |

**Tool:** `obd_daily` — `{ "date": { "type": "string", "format": "date" } }`

---

## 5. Existing vehicle / stats / lookups (scope `read`)

| Method | Route | Notes |
|---|---|---|
| GET | `/vehicles` | Search/list — each item includes `netWeightKg` (batched `SP_Chatbot_VehicleObdNetBatch`) |
| GET | `/vehicles/{id}` | Detail — OBD net + `obdList` from `SP_Chatbot_VehicleWeights` (not CMS AttachObdList) |
| GET | `/vehicles/{id}/weights` | Full weigh snapshot: header (kg) + deliveries + troughs + multi-weight |
| GET | `/vehicles/audio?plate=&date=&top=&checkReachable=` | Scale/trough audio URLs + history (literal route; plates unmasked) |
| GET | `/vehicles/{id}/audio` | Same payload scoped to one trip id (+ plate history) |
| GET | `/vehicles/by-plate/{plate}` | Page of **detail** DTOs (incl. `netWeightKg` / OBD) |
| GET | `/vehicles/stage/{stage}` | Board alias (+ `netWeightKg`) |
| GET | `/vehicles/{id}/trough-weights` | TroughWeight history |
| GET | `/stats/summary` | Day totals + stage counts |
| GET | `/stats/counts-by-stage` | Board counts |
| GET | `/lookups`, `/lookups/{type}` | AllCode whitelist |

Stages: `registered|factory|processing|call_scale|weighed_in|trough|weighed_out|all`

### OBD net weight (correct logic)

**Wrong (old CMS / linked ObdId only):** sum NetWeight of the single ObdConfig row pointed by `VehicleInspectionObd.ObdId`.

**Correct (chatbot SPs):** for each `Delivery` linked to the trip, take that delivery’s `LoadingDate` (from the linked ObdConfig row), take **latest `Version`** on that date, then **SUM all ObdConfig lines** for `Delivery + LoadingDate + Version`.

| Trip Id | Expected `netWeightKg` | Notes |
|---|---|---|
| 8681 | **5375** | delivery 83748949 v3: 625+4000+750 |
| 8570 | **20875** | 83729389 15500 + 83733709 5375 (v13) |
| 8690 | **57702** | 23001+15696+19005 |

SQL: `Database/Chatbot/12_sp_chatbot_vehicle_weights.sql` — `SP_Chatbot_VehicleWeights`, `SP_Chatbot_VehicleObdNetBatch`. Manual: `Database/Chatbot/tests/12_vehicle_weights_golden.sql`.

Cache: `ChatbotApi:Cache:KeyPrefix` default **`chatbot:binh_duong:v3`** so old masked/zero payloads are not served.

### Vehicle audio (scale / trough calls)

| | |
|---|---|
| **Routes** | `GET /api/chatbot/vehicles/audio?plate=&date=&top=&checkReachable=` · `GET /api/chatbot/vehicles/{id}/audio` |
| **Scope** | read |
| **SP** | `SP_Chatbot_VehicleAudio` (`Database/Chatbot/15_sp_chatbot_vehicle_audio.sql`) |
| **Auth** | read API key (same as other `/api/chatbot` routes) |
| **Cache** | prefix `chatbot:binh_duong:v3`, endpoint `vehicles/audio`, TTL `TtlVehiclesAudioSeconds` (default 10 s); reachability probes cached 60 s |
| **Validation** | 400 `VALIDATION_ERROR` if plate route called without `plate`, or id ≤ 0 |
| **Not found** | 404 `NOT_FOUND` when no trips and no `VehicleAudio` history |

**Response `data`**

```json
{
  "plate": "50H75528",
  "trips": [
    {
      "vehicleInspectionId": 8681,
      "registerDate": "2026-11-12T10:00:00",
      "scaleAudioUrl": "https://be.cargillbinhduong.vn/uploads/audio/2026/11/12/audio8263_50h75528_28.mp3",
      "troughAudioUrl": "https://be.cargillbinhduong.vn/uploads/audio/2026/11/12/audio8263_50h75528_28_mang.mp3",
      "troughNo": 2,
      "troughNumberAudioUrl": "…"
    }
  ],
  "history": [
    {
      "url": "https://be.cargillbinhduong.vn/uploads/audio/2026/11/12/audio8263_50h75528_28.mp3",
      "kind": "scale",
      "sourceInspectionId": 8263,
      "createdAt": "2026-11-12T10:05:00"
    }
  ],
  "latest": {
    "scaleAudioUrl": "…",
    "troughAudioUrl": "…"
  },
  "messageVi": "Đã tìm thấy …"
}
```

- **Trips** come from `VehicleInspection.AudioPath` / `AudioPathMang` (current links; later trips may reuse an earlier file).
- **History** from `dbo.VehicleAudio`; `kind` = `trough` if URL contains `_mang`, else `scale`; `sourceInspectionId` parsed from `audio{Id}_…`.
- **`checkReachable=true`**: parallel HEAD (fallback ranged GET), ~1.5 s timeout, max ~10 URLs; adds `reachable` / `*Reachable` flags (`true|false|null`). Sampled plate files on `be.cargillbinhduong.vn` often 404 while control `/audio/an_toan.mp3` returns 200.
- Does **not** use or create `SP_GetDetailVehicleAudioByPlateNumber`.

**Tool**

```json
{
  "name": "get_vehicle_audio",
  "description_vi": "Link audio gọi cân / gọi máng theo biển hoặc Id chuyến; lịch sử VehicleAudio; optional kiểm tra URL còn mở.",
  "description_en": "Scale/trough call audio URLs by plate or trip id; VehicleAudio history; optional URL reachability.",
  "parameters": {
    "type": "object",
    "properties": {
      "plate": { "type": "string" },
      "vehicleInspectionId": { "type": "integer" },
      "date": { "type": "string", "format": "date" },
      "top": { "type": "integer", "default": 20, "minimum": 1, "maximum": 100 },
      "checkReachable": { "type": "boolean", "default": false }
    }
  }
}
```

---

## 6. Write endpoints (disabled by default)

Kept in code; require `ChatbotApi:WritesEnabled=true` **and** scope `write`.

| Method | Route | When disabled |
|---|---|---|
| POST | `/vehicles/register` | **404** `WRITES_DISABLED`, hidden from Swagger |
| POST | `/vehicles/{id}/status` | same |
| PATCH | `/vehicles/{id}/notes` | same |

---

## 7. HTTP status & codes

| HTTP | `code` | Ý nghĩa |
|---|---|---|
| 200 | `OK` | Thành công |
| 400 | `VALIDATION_ERROR` | Sai input (thiếu plate và phoneLast4, v.v.) |
| 401 | `UNAUTHORIZED`, `AUTH_NOT_CONFIGURED` | Key |
| 403 | `FORBIDDEN` | Thiếu scope |
| 404 | `NOT_FOUND`, `WRITES_DISABLED` | Không thấy / write tắt |
| 409 | `AMBIGUOUS` | phoneLast4 trùng nhiều biển — xem `data.maskedPlates` |
| 500 | `SERVER_ERROR` | Lỗi hệ thống |

---

## 8. MCP / tool-calling map

| Tool name | Route | Scope | SP |
|---|---|---|---|
| `driver_my_vehicle` | GET `/driver/my-vehicle` | driver | `SP_Chatbot_DriverMyVehicle` |
| `driver_queue_position` | GET `/driver/queue-position` | driver | `SP_Chatbot_DriverQueuePosition` |
| `driver_call_status` | GET `/driver/call-status` | driver | `SP_Chatbot_DriverCallStatus` |
| `driver_inspection` | GET `/driver/inspection` | driver | `SP_Chatbot_DriverInspection` |
| `info_registration_rules` | GET `/info/registration-rules` | driver | `SP_Chatbot_InfoRegistrationRules` |
| `troughs_board` | GET `/troughs/board` | read | `SP_Chatbot_TroughsBoard` |
| `weighing_exceptions` | GET `/weighing/exceptions` | read | `SP_Chatbot_WeighingExceptions` |
| `inspections_expiring` | GET `/inspections/expiring` | read | `SP_Chatbot_InspectionsExpiring` |
| `obd_daily` | GET `/obd/daily` | read | `SP_Chatbot_ObdDaily` |
| `list_vehicles` | GET `/vehicles` | read | boards + `SP_Chatbot_VehicleObdNetBatch` |
| `get_vehicle` | GET `/vehicles/{id}` | read | detail + `SP_Chatbot_VehicleWeights` |
| `get_vehicle_weights` | GET `/vehicles/{id}/weights` | read | `SP_Chatbot_VehicleWeights` |
| `get_vehicle_audio` | GET `/vehicles/audio` or `/vehicles/{id}/audio` | read | `SP_Chatbot_VehicleAudio` |
| `get_vehicle_by_plate` | GET `/vehicles/by-plate/{plate}` | read | boards + detail + weights |
| `get_stats_summary` | GET `/stats/summary` | read | `SP_CountTotalVehicleInspectionSynthetic` |
| `get_lookup` | GET `/lookups/{type}` | read | AllCode |

Write tools (`register_vehicle`, `update_vehicle_status`, `update_vehicle_notes`) chỉ bật khi `WritesEnabled=true`.

---

## 9. Deploy SQL

1. Restore / use a **copy** of `Cargill_BinhDuong_v2`
2. Run scripts **00–15** in order — see `Database/Chatbot/README.md` (already deployed? run **11→12→13→14→15**)
3. Create login outside repo; map to role `chatbot_reader` (EXECUTE only)
4. Point CMS connection (secret store) at the DB after validation
5. Set `ChatbotApi:Keys` with `driver` and `read` keys; keep `WritesEnabled=false`
6. Set `ChatbotApi:Cache:KeyPrefix` to `chatbot:binh_duong:v3` (or leave default)
7. **Do not** run `PROPOSAL_indexes_REQUIRES_OWNER_APPROVAL.sql` unless the owner approves (existing tables)
8. **Do not** alter `SP_GetVehicleInspectionObdByVehicleIds` or other non-chatbot objects

**Do not** commit real connection strings or API keys.

---

## 10. Latency budget, Redis cache, staleness

**Target:** every `/api/chatbot` **read** responds within **300 ms** server-side (**p95 ≤ 300 ms**).

### Cache design (cache-aside)

| Rule | Detail |
|---|---|
| Client | Reuses CMS `RedisConn` + existing Redis config in appsettings (`Redis` / `db_common`). **No new secrets.** |
| Keys | `{KeyPrefix}:{gen}:{endpoint}:{paramHash}` — default prefix **`chatbot:binh_duong:v3`**; plate+phone **hashed**; never raw PII in keys |
| Fail-open | Redis down / slow (~`RedisTimeoutMs` 50 ms) → fall through to SQL; **never** fail the request |
| Invalidation | **TTL-only** (no hooks into `UpdateStatus` / registration import / SignalR). Staleness ≤ TTL below |
| SQL timeout | `ChatbotApi:Cache:SqlCommandTimeoutSeconds` (default 2 s) on chatbot SP commands |

### TTL & staleness by endpoint

| Endpoint | TTL (default) | Max staleness | Notes |
|---|---|---|---|
| `driver/my-vehicle`, `queue-position`, `call-status`, `inspection` | 5 s | ~5 s | Live driver answers |
| `troughs/board` | 5 s | ~5 s | Occupancy board |
| `vehicles*`, `stats/*`, `vehicles/audio` | 10–20 s | ~20 s | Boards / day totals / audio links |
| `audio/reachable` (URL probe) | 60 s | ~60 s | Only when `checkReachable=true` |
| `weighing/exceptions` | 15 s | ~15 s | Ops exceptions |
| `obd/daily`, `inspections/expiring` | 30 s | ~30 s | Daily / near-term lists |
| `info/registration-rules` | 120 s | ~2 min | Config-like |
| `lookups*` | 300 s | ~5 min | AllCode whitelist |

Adjust via `ChatbotApi:Cache:Ttl*Seconds` in appsettings (see `appsettings.Chatbot.example.json`).

### Observability

- Middleware on `/api/chatbot` only: logs `totalMs`, `cache` (hit/miss/error/bypass), `cacheMs`, `sqlMs`
- Response header: `Server-Timing: total;dur=…, cache;dur=…;desc="hit|miss", sql;dur=…`
- Warning log when `totalMs > LatencyBudgetMs` (300)

### Benchmark

Owner can run against local CMS:

```powershell
.\Scripts\chatbot_latency_benchmark.ps1 -BaseUrl https://localhost:64005 -ApiKey <read-key> -Iterations 30
```

Reports p50 / p95 / max per endpoint (flag when p95 > 300).

### Optional indexes (owner approval)

File: `Database/Chatbot/PROPOSAL_indexes_REQUIRES_OWNER_APPROVAL.sql` — **not** in 00–10. Proposed indexes:

| Table | Columns | Benefit |
|---|---|---|
| `VehicleInspection` | `(RegisterDateOnline, Id)` INCLUDE status/plate/phone… | Business-date window for driver/queue SPs |
| `VehicleInspection` | `(TroughType, RegisterDateOnline)` INCLUDE trough fields | Trough board |
| `ObdConfig` | `(LoadingDate)` INCLUDE `ObdId`, weights, ship-to | OBD daily aggregates |

### Deferred (needs owner approval — not in this PR)

Cache generation bump from CMS write paths (`CarController.UpdateStatus`, `RegistrationImportService`) would reduce TTL staleness but **changes existing non-chatbot code paths**. Prefer TTL-only unless owner approves additive fail-safe hooks later.
