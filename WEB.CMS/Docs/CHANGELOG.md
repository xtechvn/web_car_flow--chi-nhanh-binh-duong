# CHANGELOG – WEB.CMS

Mỗi lần thay đổi code phải thêm một mục mới ở đầu file: ngày, mục đích, danh sách file, lưu ý vận hành.

---

## 2026-12-13 – Chatbot Admin demo: full phones + full plates (unmask)

**Mục đích:** Owner “mở hết”. List/by-plate/detail overlay SĐT đầy đủ từ `SP_Chatbot_VehiclePhonesBatch`. Driver 409 AMBIGUOUS trả `plates[]` và `maskedPlates[]` cùng biển đầy đủ. Cache `KeyPrefix` → `chatbot:binh_duong:v3`. SQL `14_alter_chatbot_open_unmask.sql` (chỉ object chatbot).

---

## 2026-12-13 – Fix reserved alias `AS LineNo` in chatbot weights SP

**Mục đích:** `AS LineNo` (LINENO reserved) làm SQL Server lỗi; đổi thành `AS [LineNo]`; `AS Count` → `AS [Count]`. Thêm unit test ScriptDom quét `Database/Chatbot/*.sql` bắt alias reserved chưa bracket.

---

## 2026-12-13 – Chatbot OBD net weight fix + GET weights + open driver phone

**Mục đích:** Sửa logic khối lượng OBD (không cộng dòng ObdId liên kết đơn lẻ). Với mỗi Delivery gắn trip: lấy `LoadingDate` của Delivery đó, `MAX(Version)` trong ngày, `SUM` **tất cả** dòng ObdConfig. Bổ sung `GET /vehicles/{id}/weights`; `netWeightKg` trên list/by-plate (batch); bump cache `KeyPrefix` → `chatbot:binh_duong:v2`. Driver demo Admin: trả `phoneNumber` đầy đủ.

**SQL (chatbot only):** `12_sp_chatbot_vehicle_weights.sql` (`SP_Chatbot_VehicleWeights`, `SP_Chatbot_VehicleObdNetBatch`, ALTER weighing-exceptions), `13_alter_driver_open_phone.sql`. **Không** đụng `SP_GetVehicleInspectionObdByVehicleIds`.  
**Golden:** 8681→5375, 8570→20875, 8690→57702 — `Database/Chatbot/tests/12_vehicle_weights_golden.sql`.  
**API/DTO:** `netWeightKg`, `ChatbotVehicleWeightsDto`; by-plate trả detail.  
**Config:** `ChatbotApi:Cache:KeyPrefix=chatbot:binh_duong:v2`.

---

## 2026-12-13 – Driver lookup: plate **or** phoneLast4 (+ AMBIGUOUS)

**Mục đích:** 4 endpoint tài xế nhận `plate` và/hoặc `phoneLast4` (không bắt buộc cả hai). Phone-only trùng nhiều biển → HTTP 409 `AMBIGUOUS` + `maskedPlates`.

**SQL:** `fn_Chatbot_MaskPlate`, `fn_Chatbot_DriverResolveIdentity`; ALTER `SP_Chatbot_Driver*` trong `01`–`04` và `11_alter_driver_lookup_plate_or_phone.sql`.  
**API:** docs §3; cache key `p:…|h:…`. Không đổi SP/table CMS ngoài chatbot.

---

## 2026-12-13 – Chatbot read latency: Redis cache-aside + p95 ≤ 300 ms

**Mục đích:** Mọi GET `/api/chatbot` target p95 ≤ 300 ms server-side; cache-aside Redis (reuse `RedisConn` / appsettings hiện có); fail-open; TTL-only (không hook CMS write paths).

**Mới:** `WEB.CMS/Chatbot/Cache/*`, `Middleware/ChatbotLatencyMiddleware`, `Scripts/chatbot_latency_benchmark.ps1`, tests cache hit/miss/fail-open.  
**Config:** `ChatbotApi:Cache` (TTL per endpoint, RedisTimeoutMs=50, LatencyBudgetMs=300).  
**SQL:** chỉ SP mới / timeout trên chatbot repo; `PROPOSAL_indexes_REQUIRES_OWNER_APPROVAL.sql` — **không** chạy trong 00–10.  
**Docs:** `docs/chatbot-api.md` mục 10 (budget / TTL / staleness).  
**Không đổi:** `CarController`, `RegistrationImportService`, SP/table CMS hiện có.

---

## 2026-12-13 – Fix `SP_Chatbot_ObdDaily`: ObdConfig PK is `ObdId`

**Mục đích:** Script `09_sp_chatbot_obd_daily.sql` dùng `O.Id` → lỗi Msg 207 trên DB thật (cột là `ObdId`).  
**Sửa:** CTE dùng `O.ObdId`; thêm unit test chặn tham chiếu cột ObdConfig không có trong schema/entity.  
**10_role** không đổi. Deploy lại chỉ cần chạy `09` (và test) trên DB đã chạy 00–08.

---

## 2026-12-13 – Chatbot read-only Q&A (scopes + driver/ops endpoints)

**Mục đích:** Chatbot chỉ Q&A đọc. Write tắt mặc định; thêm scope `driver`/`read`/`write`; endpoint tài xế + board nội bộ; SP trong `Database/Chatbot/`.

**Config:** `ChatbotApi:WritesEnabled=false` (default) → register/status/notes trả 404 + ẩn Swagger.  
**Scopes:** `driver` → `driver/*` + `info/*`; `read` → mọi GET; `write` → ghi (unused khi WritesEnabled=false).  
**SQL:** `Database/Chatbot/*.sql` — chạy trên DB copy trước; role `chatbot_reader` EXECUTE-only.  
**Contract:** `docs/chatbot-api.md` (tool schemas VI/EN).

**Endpoint mới:**  
`GET driver/my-vehicle|queue-position|call-status|inspection`, `GET info/registration-rules`,  
`GET troughs/board`, `GET weighing/exceptions`, `GET inspections/expiring`, `GET obd/daily`.  
Detail `vehicles/{id}` / `by-plate` bổ sung OBD + `weightApproveStatus`.

---

## 2026-12-13 – Chatbot / MCP HTTP API (`/api/chatbot`)

**Mục đích:** API riêng cho chatbot LangGraph (MCP tools) đọc/ghi luồng xe; không đổi hành vi controller CMS hiện có.

**Auth:** Header `X-Api-Key` (`ChatbotApi:Keys` trong appsettings) — tách quyền `read` / `write`.  
**Swagger:** `/swagger/chatbot`  
**Contract:** `docs/chatbot-api.md`  
**Config mẫu:** `WEB.CMS/appsettings.Chatbot.example.json` (merge vào `appsettings.json` trên server).

**Endpoint chính:** `GET/POST/PATCH /api/chatbot/vehicles*`, `GET /api/chatbot/stats/*`, `GET /api/chatbot/lookups*`.  
Write đi qua `RegistrationImportService` + cùng rule `UpdateStatus` type 1/2/3/7/8/9; audit qua ILogger + Telegram.

---

## 2026-10-29 – Listing đăng kiểm: dòng mới lên đầu, highlight, phân trang

- Import/thêm mới/sửa: biển vừa thao tác lên đầu trang 1, nền xanh nhạt + tag `Mới`
- Bỏ scroll dọc cố định 400px; bảng giãn theo trang
- Phân trang 20/50/100

---

## 2026-10-28 – Đăng kiểm: Excel import/export + hệ số trọng lượng tối đa

**Mục đích:** Xuất/nhập Excel đăng kiểm; cấu hình hệ số `VehicleWeightMax = VehicleWeight × hệ số` (mặc định 1.1).

**Excel**

- Header bắt buộc (tiếng Việt không dấu): `STT`, `bien-so-xe`, `ngay-dang-kiem`, `ngay-het-han-dang-kiem`, `trong-luong-xe-theo-dang-kiem-kg`
- File sai cột → báo lỗi + hướng dẫn / nút **Tải mẫu Excel**
- Biển số đã có → cập nhật (replace) và hiện alert các biển được cập nhật
- Ngày `dd/MM/yyyy`; trọng lượng tối đa tính theo hệ số lúc import

**Hệ số:** Cấu hình `/Configuration` (`AllCode.Type = VEHICLE_WEIGHT_MAX_RATIO`, Description = `1.1`). Chỉ áp dụng thêm mới / sửa / import, không tính lại dữ liệu cũ.

**SQL:** `Scripts/seed_vehicle_weight_max_ratio.sql` (CMS tự seed nếu thiếu).

---

## 2026-10-28 – upload-audio trả location_type + location_name

**Mục đích:** Cùng endpoint `https://be.cargillbinhduong.vn/api/vehicleaudio/upload-audio` cho nhiều chi nhánh; n8n cần biết file thuộc nhà máy nào.

**Sửa:** `VehicleAudioController.UploadAudio` / `GetListNoAudio` thêm `location_type`, `location_name`.

| `location_type` | `location_name` |
|---|---|
| 0 / 1 | `Ha_Nam` |
| 2 | `Long_An` |
| 3 | `Binh_Dinh` |
| 4 | `Binh_Duong` |

Response mẫu: `{ "status": 0, "url": "...mp3", "booking_id": 9066, "location_type": 3, "location_name": "Binh_Dinh" }`

---

## 2026-10-28 – location_type 3 = Bình Định (Cargill_BinhDinh)

**Mục đích:** n8n `LocationType=3` là nhà máy **Bình Định**, không phải Bình Dương. Booking 9063 (`30E45333`) nằm trên `Cargill_BinhDinh`.

**Sửa**

| File | Thay đổi |
|---|---|
| `appsettings.json` | `ConnectionString` Bình Dương (`10.0.101.9`); `ConnectionString3` → `Cargill_BinhDinh` |
| `Common/BranchConnectionResolver.cs` | 0/1 Hà Nam, 2 Long An, **3 Bình Định**, 4 Bình Dương |
| `Entities/ConfigModels/DataBaseConfig.cs` | Comment đúng catalog |
| `Controllers/API/VehicleAudioController.cs` | Tên chi nhánh trong 404 |

**n8n:** `LocationType=3` + `booking_id=9063` → DB Bình Định. Audio CMS Bình Dương dùng `LocationType=4`.

---

## 2026-10-28 – 404 upload-audio: báo booking đang ở chi nhánh nào

**Mục đích:** n8n gửi `booking_id=9063` + `location_type=3` — 9063 không có trên Bình Dương (max Id ~8091), có trên Long An và Hà Nam. 404 ghi `found_in` để khỏi đoán.

**Sửa:** `VehicleAudioController.UploadAudio` — khi không thấy trên DB đang chọn, dò 2 chi nhánh còn lại.

**n8n:** `LocationType` phải lấy từ message queue (1 Hà Nam / 2 Long An / 3 Bình Dương), **không hard-code 3** cho mọi job.

---

## 2026-10-28 – LocationType 3 = Bình Dương trên API CMS

**Mục đích:** n8n chuyển URL sang `https://be.cargillbinhduong.vn`. `3` là nhà máy Bình Dương (`Cargill_BinhDuong_v2`). Bổ sung key + endpoint cho đủ luồng TTS.

**Sửa**

| File | Thay đổi |
|---|---|
| `appsettings.json` | Thêm `ConnectionString3` (cùng catalog Bình Dương) |
| `Entities/ConfigModels/DataBaseConfig.cs` | Property `ConnectionString3` |
| `Common/BranchConnectionResolver.cs` | 0/1 Hà Nam, 2 Long An, **3 Bình Dương** |
| `Controllers/API/VehicleAudioController.cs` | `GetListNoAudio` (query `LocationType` / `location_type`, mặc định 3) |

**n8n (host Bình Dương)**

| Field | Giá trị |
|---|---|
| 0 / 1 | Hà Nam |
| 2 | Long An |
| **3** | **Bình Dương** |

- `POST /api/vehicleaudio/upload-audio` form `booking_id`, `file`, `LocationType=3`
- `GET /api/vehicleaudio/GetListNoAudio?LocationType=3`

**Lưu ý:** Publish `Web.Cargill.CMS.dll` + merge `ConnectionString3` vào appsettings server, recycle IIS.

---

## 2026-10-28 – upload-audio nhận LocationType = 3

**Mục đích:** n8n gửi field `LocationType` (PascalCase) thì ASP.NET không bind vào `location_type` → mặc định sai DB → 404 Không tìm thấy booking.

**Sửa**

| File | Thay đổi |
|---|---|
| `Controllers/API/VehicleAudioController.cs` | Đọc `LocationType` / `locationType` / `location_type` (form + query); 404 trả kèm booking_id + location_type |
| `Common/BranchConnectionResolver.cs` | Case 3 rõ; fallback `ConnectionString3` / `ConnectionString_binhduong` |

**n8n:** form-data `LocationType=3` hoặc `location_type=3` đều vào DB Bình Dương.

**Lưu ý:** Publish `Web.Cargill.CMS.dll`. API Hà Nam (`Web.Cargill.Api`) sửa cùng logic — publish DLL + đảm bảo server có `ConnectionString3` hoặc `ConnectionString_binhduong`.

---

## 2026-10-27 – upload-audio: không SELECT cột chỉ có trên DB Bình Dương

**Mục đích:** Production Long An/Hà Nam lỗi `Invalid column name CSNotes, DiffClassify, GoodsType, Rank, VehicleWeightIn, VehicleWeightOut` vì EF load full entity CMS.

**Sửa:** `VehicleAudioController.UploadAudio` — `Select` Id/VehicleNumber/RecordNumber; `UPDATE AudioPath` bằng SQL parameterized (EF 6 không có `ExecuteUpdateAsync`); insert `VehicleAudio` như cũ.

**Lưu ý:** Publish lại `Web.Cargill.CMS.dll`. Không cần SQL.

---

## 2026-10-27 – upload-audio CMS: chọn DB theo location_type (thay API Hà Nam)

**Mục đích:** n8n TTS bỏ `api-cargillhanam.../upload-audio` (CDN static-image chết). Gọi CMS Bình Dương `POST /api/vehicleaudio/upload-audio` với `location_type` để ghi `AudioPath` đúng DB chi nhánh. File lưu local `wwwroot/uploads/audio`.

**Không** nhét vào `/api/registration-queue/receive` (đăng ký xe, JSON, Site lock).

**Sửa / thêm**

| File | Thay đổi |
|---|---|
| `Common/BranchConnectionResolver.cs` | Hàm chung: 0/1 → `ConnectionString1` (Hà Nam), 2 → `ConnectionString2` (Long An), 3 → `ConnectionString` (Bình Dương) |
| `Controllers/API/VehicleAudioController.cs` | Form thêm `location_type` (mặc định 3) |
| `Entities/ConfigModels/DataBaseConfig.cs` | `ConnectionString1`, `ConnectionString2` |
| `appsettings.json` | Hai connection Hà Nam / Long An; **không** đổi `ConnectionString` CMS |

**n8n:** URL `https://be.cargillbinhduong.vn/api/vehicleaudio/upload-audio`; field `file` (không `file.mp3`); `location_type` 1/2/3.

**Lưu ý production:** merge 2 key vào `appsettings.json` đang chạy, không đè cả file. Recycle IIS. `wwwroot/uploads` ghi được.

---

## 2026-10-26 – Tắt log Telegram đo thời gian UpdateVehicleInspection

**Mục đích:** Log `UpdateVehicleInspection - VehicleInspectionDAL time: N` không phải lỗi, chỉ đo mili-giây mỗi lần cập nhật xe. Mỗi thao tác CMS (gọi máng, cân, đổi trạng thái) spam group Telegram.

**Sửa:** `DAL/VehicleInspectionDAL.cs` — bỏ `Stopwatch` + `InsertLogTelegram` sau SP update. Catch exception vẫn gửi Telegram như cũ.

**Lưu ý:** Restart WEB.CMS.

---

## 2026-10-26 – Báo cáo: không crash khi SP thống kê không trả dòng

**Mục đích:** `GetTotalWeightByWeightGroup` (và 2 API biểu đồ cùng kiểu) ném `ArgumentNullException` khi DAL trả `null` vì không có dữ liệu / SP lỗi. Ngày không có xe thì chart nhận mảng rỗng, `isSuccess = true`.

**Sửa**

| File | Thay đổi |
|---|---|
| `Controllers/SummaryReportController.cs` | `?? new List<>()` trước `Select` cho WeightGroup, TroughType, ByHour |
| `DAL/VehicleInspectionDAL.cs` | 3 hàm thống kê trả list rỗng thay vì `null` |
| `Repositories/VehicleInspectionRepository.cs` | Catch cũng trả list rỗng |

**Lưu ý:** Restart WEB.CMS. Không cần SQL. Mở `/SummaryReport` chọn ngày không có dữ liệu: API không còn báo Telegram NullException.

---

## 2026-10-17 – WeighedInput: multi-SKU Hàng xá + cột đúng wireframe

**Mục đích:** Chọn **Hàng xá** → nhập nhiều SKU (cân nặng thực tế) trên 1 dòng xe; thêm/xóa SKU; lưu DB. Sắp cột theo wireframe (13 cột).

**DB:** `Scripts/vehicle_weigh_in_sku.sql` — bảng `VehicleWeighInSku` + SP get/insert/update/delete (đã apply).

**Rule:** `GoodsType = 1` (Hàng xá) bật panel SKU; `= 0` (Hàng bao) giữ 1 ô `VehicleWeightIn`. Tổng SKU đồng bộ `VehicleWeightIn`.

**Cột:** STT | Giờ xử lý đăng tải | Biển số | OBD | Net cân đầu vào/SKU | Ship-to Party | Net Weight OBD | Tải ĐK | Check | Nhóm tài | Ghi chú | Loại hàng/Tiến độ | Tình trạng.

---

## 2026-10-17 – WeighedInput bổ sung theo wireframe

**Mục đích:** Giữ bảng cũ, bổ sung cột wireframe: OBD widget chung, Ship-to Party (= CustomerName), Net weight OBD, tải đăng kiểm, Check tải trọng, ghi chú, Loại hàng (Hàng bao/Hàng xá).

**DB:** chạy `Scripts/weighed_input_goods_type.sql` (đã apply trên Cargill_BinhDuong_v2): cột `VehicleInspection.GoodsType`, AllCode `GOODS_TYPE`, mở rộng `SP_GetListVehicleWeighedInput` + `sp_UpdateVehicleInspection`.

**Sửa / thêm**

| File | Thay đổi |
|---|---|
| `wwwroot/modules/obd-token.js` | Widget OBD dùng chung CartoFactory + WeighedInput |
| `Views/Car/ListWeighedInput.cshtml`, `WeighedInput.cshtml`, `weighedinput.js` | Cột mới + select GoodsType + Check |
| `cartofactory.js` / `CartoFactory.cshtml` | Gọi `_obdToken` |
| Entity/DAL/Repo/Controller | `GoodsType`, AttachObdList WeighedInput, UpdateStatus type=14 |

**Lưu ý:** Deploy WEB.CMS; Ctrl+F5. Tiến độ multi-SKU để sau (placeholder HTML).

---

## 2026-10-16 – CartoFactory: cột OBD nhận hàng (multi)

**Mục đích:** Gắn nhiều mã OBD vào từng xe ở bảng Chưa xử lý; suggest từ ObdSetting (ngày nghiệp vụ + version mới nhất); tạo mới NetWeight=0; lưu bảng quan hệ.

**Thêm mới**

| File | Nội dung |
|---|---|
| `Scripts/vehicle_inspection_obd.sql` | Bảng `VehicleInspectionObd` + SP suggest/get/attach/detach |
| `Entities/ViewModels/Car/VehicleInspectionObdModel.cs` | Model gắn OBD / suggest |

**Sửa**

| File | Thay đổi |
|---|---|
| `DAL/ObdConfigDAL.cs`, `Repositories/*ObdConfig*` | SuggestLatest, GetByVehicleIds, Attach/Detach |
| `Repositories/VehicleInspectionRepository.cs` | Load OBD khi list + Export Excel thêm cột |
| `Controllers/CarController.cs` | `SuggestObd`, `AttachVehicleObd`, `DetachVehicleObd` |
| `Views/Car/ListCartoFactory.cshtml`, `cartofactory.js`, `cms-list-page.css` | Token input cột **OBD nhận hàng** |

**Vận hành:** Chạy script `Scripts/vehicle_inspection_obd.sql` trên DB trước khi deploy CMS.

## 2026-10-16 – Chỉnh layout section + nút Xuất Excel

**Sửa**

| File | Thay đổi |
|---|---|
| `wwwroot/css/cms-list-page.css` | Title/search cùng line, cùng cỡ chữ; `th` `vertical-align: middle`; bỏ margin lệch |
| `Views/Car/*.cshtml`, `Views/ListCar/*.cshtml` | Mỗi bảng: `cms-head` (tên trái + search phải) rồi `cms-table` |
| `Views/Car/CartoFactory.cshtml` + SummaryReport | Nút **Xuất Excel**: icon trái + chữ phải |

## 2026-10-16 – Quy chuẩn UI danh sách CMS (theo mẫu ObdSetting)

**Mục đích:** Một style dùng chung cho các màn danh sách xe; ObdSetting giữ nguyên style riêng.

**Thêm mới**

| File | Nội dung |
|---|---|
| `wwwroot/css/cms-list-page.css` | `cms-page` / `cms-head` / `cms-table` / pin cột; load qua `_Layout` |

**Sửa**

| File | Thay đổi |
|---|---|
| `Views/Shared/_Layout.cshtml` | Link `cms-list-page.css` |
| `Views/Car/CartoFactory.cshtml`, `RegisteredVehicle.cshtml` | Áp dụng `cms-*`; bỏ scroll dọc cố định |
| `Views/Car/ListCartoFactory.cshtml`, `ListRegisteredVehicle.cshtml` | Pin STT/giờ/biển số; RegisteredVehicle sort mới nhất trước |
| `Views/Car/ProcessingIsLoading.cshtml`, `WeighedInput.cshtml`, `CallTheScale.cshtml` | Cùng layout `cms-*` |
| `Views/ListCar/ListVehicles.cshtml`, `CarCallList.cshtml` | Cùng layout `cms-*` |
| `Controllers/CarController.cs` | `ListRegisteredVehicle` / `ListCartoFactory`: `OrderByDescending(RegisterDateOnline)` |
| `wwwroot/modules/cartofactory.js`, `registeredvehicle.js` | Sort DESC + cột pin |

---

## 2026-10-16 – Rule cut-off: sau TIME_RESET chỉ hiện ở Danh sách xe đăng ký đến 00:00

**Mục đích:** Xe đăng ký sau giờ cut-off (AllCode.TIME_RESET, vd 17:23) không còn nhảy realtime sang
CartoFactory (trang có nút Excel, dù title UI ghi "Danh sách xe đăng ký"). Chỉ hiện ở `Car/RegisteredVehicle`
đến hết ngày; sau 00:00 ngày hôm sau mới vào CartoFactory qua SQL.

**Nguyên nhân vẫn thấy nhảy:** CMS chưa deploy bản publish theo kênh `_DK`, hoặc publisher cũ còn đẩy kênh CartoFactory.

**Sửa (chặn 3 lớp)**

| File | Thay đổi |
|---|---|
| `Services/RegistrationImportService.cs` | Sau cut-off publish Redis `_DK`; trước cut-off publish kênh CartoFactory |
| `Services/RedisSubscriberService.cs` | Nếu nhận nhầm trên kênh CartoFactory mà giờ ≥ cut-off → chuyển `ReceiveRegistration_DK`, không gửi `ReceiveRegistration` |
| `Controllers/CarController.cs` + `Views/Car/CartoFactory.cshtml` | Truyền `CART_CUTOFF_TIME` từ AllCode |
| `wwwroot/modules/cartofactory.js` | Bỏ qua SignalR `ReceiveRegistration` nếu giờ đăng ký ≥ cut-off |
| `appsettings.json` | `RealtimeChannelRegistered` |

**Lưu ý vận hành:** **Bắt buộc publish lại WEB.CMS + restart** (BackgroundService `RedisSubscriberService` chỉ nạp lúc start). Hard refresh (Ctrl+F5) trang CartoFactory.

---

## 2026-10-16 – Đẩy lại xe bị thiếu từ MongoDB + khôi phục quy tắc gốc

**Mục đích:** xe có trong MongoDB (FE đã cấp số) nhưng chưa vào SQL (message mất / n8n lỗi) được hiển thị
bằng icon nhấp nháy có số đếm cạnh tiêu đề "Danh sách xe đăng ký"; bấm icon mở lightbox để đẩy vào hệ thống.

**Khôi phục (theo yêu cầu, không đổi quy tắc dự án):**

- `SP_GetListVehicleInspection` trên `Cargill_BinhDuong_v2` đã ALTER lại đúng bản gốc (đã đối chiếu khớp).
- `Repositories/Repositories/VehicleInspectionRepository.cs` chép lại bản gốc.
- Xóa `source/Scripts/SP_GetListVehicleInspection_20261015.sql`.
- Mục 2026-10-15 bên dưới **không còn hiệu lực**.

**Thêm mới**

| File | Nội dung |
|---|---|
| `Services/RegistrationImportService.cs` | Kiểm tra xe đã có trong SQL + insert (có khóa), publish realtime, queue audio. Dùng chung cho API n8n và đẩy lại |
| `Services/RegistrationRecoveryService.cs` | Tính đợt hiện tại từ `TIME_RESET`, đối chiếu MongoDB ↔ SQL, đẩy xe thiếu theo số thứ tự |
| `Controllers/RegistrationRecoveryController.cs` | `Count`, `Popup`, `Push` (`[CustomAuthorize]`) |
| `Views/RegistrationRecovery/Popup.cshtml` | Lightbox danh sách xe thiếu + nút "Đẩy vào hệ thống" |
| `wwwroot/modules/registrationRecovery.js` | Đếm mỗi 30 giây, hiện/ẩn icon, mở lightbox, đẩy |

**Sửa**

| File | Thay đổi |
|---|---|
| `Controllers/API/RegistrationQueueController.cs` | Dùng `RegistrationImportService`; xe đã có trong SQL → `200 DUPLICATE` |
| `Views/Car/CartoFactory.cshtml` | Icon nhấp nháy + số đếm cạnh tiêu đề, CSS, nạp `registrationRecovery.js` |
| `Program.cs` | Đăng ký `RegistrationImportService`, `RegistrationRecoveryService` (singleton) |
| `appsettings.json` | Thêm section `MongoServer` |
| `Docs/README.md` | Thay mục 4.1 bằng quy tắc gốc, thêm mục 4.2 + sơ đồ, bảng cấu hình |

Bản sao trước khi sửa: `binh_duong/_backup/WEB.CMS_before_recovery_20261015/`.

**Lưu ý vận hành**

- Deploy phải thêm section `MongoServer` vào `appsettings.json` trên server; server CMS phải kết nối được MongoDB `103.163.216.60:27017`.
- Kiểm tra đọc dữ liệu thật lúc triển khai (không ghi): đợt 15/10 17:18 → 16/10 17:18 thiếu 4 xe – số 1 `30E45321`, 2 `30E11111`, 6 `30E4555`, 7 `30E852`.

---

## 2026-10-15 – Sửa màn "Danh sách xe đăng ký" không hiện xe (ĐÃ KHÔI PHỤC ngày 2026-10-16)

**Nguyên nhân:**
1. `SP_GetListVehicleInspection` lấy mốc đầu đợt = giờ đăng ký của xe `RecordNumber = 1`. Xe số 1–7 đợt 16/10 bị mất
   (n8n xóa message khỏi queue khi API lỗi SSL) → mốc NULL → danh sách trống.
2. CMS luôn dùng giờ reset hôm nay → xe đăng ký sau giờ chốt chỉ hiện từ 00:00.

**Sửa**

| File | Thay đổi |
|---|---|
| `Repositories/Repositories/VehicleInspectionRepository.cs` (`GetListCartoFactory`) | Đã qua giờ reset → dùng giờ reset ngày mai |
| `Scripts/SP_GetListVehicleInspection_20261015.sql` (mới, **đã chạy trên `Cargill_BinhDuong_v2`** lúc 22:58 15/10) | Lọc `[mốc − 1 ngày, mốc)`, bỏ phụ thuộc xe số 1 |
| `WEB.CMS/Docs/README.md` | Thêm mục 4.1 + sơ đồ |

Bản cũ: `binh_duong/_backup/SQL_before_window_fix_20261015/` (SP + Repository).

**Lưu ý vận hành**

- Phải deploy lại WEB.CMS (DLL `Repositories`) thì phần "hiện ngay sau giờ chốt" mới có hiệu lực; SP đã áp dụng ngay.
- Node RabbitMQ Trigger trên n8n phải đặt *Delete From Queue When = When Execution Finishes Successfully*.

---

## 2026-10-04 – Workflow n8n mẫu (chỉ tài liệu)

| File | Thay đổi |
|---|---|
| `Docs/n8n-registration-consumer.json` | Mới: Code parse `content` → HTTP Request gọi API → IF 200/400 ack, lỗi khác Stop and Error |
| `Docs/README.md` | Mục 7: hướng dẫn dán workflow vào n8n |

---

## 2026-10-04 – API nhận đăng ký xe từ n8n

**Mục đích:** n8n đọc queue `QUEUE_CAR_REGISTRATION_BINH_DUONG` (do XTECH-FRONTEND đẩy vào)
rồi gọi API này để ghi bảng `VehicleInspection`, thay cho luồng cũ gọi `api.longancargill.com`.

**Thêm mới**

| File | Nội dung |
|---|---|
| `Controllers/API/RegistrationQueueController.cs` | `POST /api/registration-queue/receive`: API key, validate, idempotent theo `MessageId`, gọi `sp_InsertVehicleInspection`, publish realtime, đẩy queue audio |
| `Models/RegistrationQueueMessage.cs` | Hợp đồng message (giống XTECH-FRONTEND) |
| `Docs/README.md`, `Docs/CHANGELOG.md` | Tài liệu |

**Sửa**

| File | Thay đổi |
|---|---|
| `Services/RedisConn.cs` | `Connect()` chỉ tạo 1 kết nối (có lock, `abortConnect=false`); thêm `EnsureConnected`, `SetIfNotExistsAsync`, `SetAsync(TimeSpan)`, `DeleteAsync` |
| `appsettings.json` | Thêm section `RegistrationConsumer` (`ApiKey`, `Site`, `RealtimeChannel`, `ProcessedKeyHours`) |

Bản sao trước khi sửa: `binh_duong/_backup/WEB.CMS_before_n8n_api_20261004/`.

**Lưu ý vận hành**

- Deploy phải bổ sung section `RegistrationConsumer` vào `appsettings.json` trên server và nhập cùng API key vào n8n.
- n8n phải ack message sau khi API trả 200 (xem README mục 7).
