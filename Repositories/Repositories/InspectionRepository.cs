using DAL;
using Entities.ConfigModels;
using Entities.Models;
using Entities.ViewModels;
using Entities.ViewModels.Car;
using Microsoft.Extensions.Options;
using Repositories.IRepositories;
using OfficeOpenXml;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Utilities;
using Utilities.Contants;

namespace Repositories.Repositories
{
    public class InspectionRepository : IInspectionRepository
    {
        private readonly InspectionDAL _inspectionDAL;
      
        public InspectionRepository(IOptions<DataBaseConfig> dataBaseConfig)
        {
            _inspectionDAL = new InspectionDAL(dataBaseConfig.Value.SqlServer.ConnectionString);
            
        }
        public async Task<List<InspectionModel>> GetListInspection(InspectionSearchModel searchModel)
        {
            try
            {
                var data = await _inspectionDAL.GetListInspection(searchModel) ?? new List<InspectionModel>();
                // #5: luôn gắn TrangThai theo D (ExpirationDate) vs hôm nay — kể cả khi SP chưa trả cột
                foreach (var item in data)
                {
                    item.TrangThai = ResolveInspectionStatus(item.ExpirationDate);
                }
                return data.OrderByDescending(x => x.Id).ToList();
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetListInspection - InspectionRepository: " + ex);
            }
            return null;
        }  
        public async Task<InspectionModel> GetDetailInspectionById(int id)
        {
            try
            {
                return await _inspectionDAL.GetDetailInspectionById(id);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetListInspection - InspectionRepository: " + ex);
            }
            return null;
        }
        public async Task<int> InsertInspection(Inspection model)
        {
            try
            {

                return await _inspectionDAL.InsertInspection(model);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("InsertInspection - InspectionRepository: " + ex);
            }
            return -1;
        }
        public async Task<int> UpdateInspection(Inspection model)
        {
            try
            {

                return await _inspectionDAL.UpdateInspection(model);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateInspection - InspectionRepository: " + ex);
            }
            return -1;
        }
        public async Task<Inspection> CheckVehicleNumber(string VehicleNumber)
        {
            try
            {

                return await _inspectionDAL.CheckVehicleNumber(VehicleNumber);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateInspection - InspectionRepository: " + ex);
            }
            return null;
        }

        /// <summary>#38: K = J × 1.097</summary>
        public const decimal WeightMaxFactor = 1.097m;

        public const string ColStt = "STT";
        public const string ColBienSo = "bien-so-xe";
        public const string ColSoKhungXe = "so-khung-xe-6-ky-tu";
        public const string ColNgayHetHanXe = "ngay-het-han-dang-kiem-xe";
        public const string ColKlcc = "klcc-xe-tai-hoac-kl-keo-theo";
        public const string ColBienRoMooc = "bien-so-ro-mooc";
        public const string ColKlRoMooc = "kl-ban-than-ro-mooc";
        public const string ColSoKhungRoMooc = "so-khung-ro-mooc-6-ky-tu";
        public const string ColNgayHetHanRoMooc = "ngay-het-han-dang-kiem-ro-mooc";
        // Legacy headers
        public const string ColSoKhung = "so-khung-6-ky-tu";
        public const string ColNgayDk = "ngay-dang-kiem";
        public const string ColNgayHetHan = "ngay-het-han-dang-kiem";
        public const string ColTrongLuong = "trong-luong-xe-theo-dang-kiem-kg";

        private static string Last6Chassis(string raw)
        {
            if (string.IsNullOrWhiteSpace(raw)) return null;
            var chassis = new string(raw.Where(char.IsLetterOrDigit).ToArray()).ToUpperInvariant();
            if (chassis.Length == 0) return null;
            return chassis.Length > 6 ? chassis.Substring(chassis.Length - 6) : chassis;
        }

        /// <summary>#5: Còn hạn nếu D ≥ hôm nay; Hết hạn nếu D thiếu hoặc D &lt; hôm nay.</summary>
        public static string ResolveInspectionStatus(DateTime? expirationDate)
        {
            if (!expirationDate.HasValue || expirationDate.Value.Date < DateTime.Today)
                return "Hết hạn";
            return "Còn hạn";
        }

        /// <summary>
        /// Mã TT đăng kiểm dùng trên B1 / RegisteredVehicle:
        /// 1 Chưa có · 2 Còn hạn · 3 Sắp hết hạn (≤7 ngày) · 4 Hết hạn.
        /// So sánh theo ngày (không giờ) — tránh báo Hết hạn oan.
        /// </summary>
        public static int ResolveInspectionStatusCode(DateTime? expirationDate)
        {
            if (!expirationDate.HasValue) return 1;
            var d = expirationDate.Value.Date;
            var today = DateTime.Today;
            if (d < today) return 4;
            if ((d - today).TotalDays <= 7) return 3;
            return 2;
        }

        /// <summary>J = E−G nếu G≠0, ngược lại J = E. K = J × 1.097.</summary>
        public static void ApplyEgJkFormula(Inspection model)
        {
            if (model == null) return;
            var e = model.KlccWeight ?? model.VehicleWeight ?? 0m;
            var g = model.TrailerWeight ?? 0m;
            model.KlccWeight = e;
            model.TrailerWeight = g;
            var j = g != 0m ? e - g : e;
            if (j < 0m) j = 0m;
            model.VehicleWeight = Math.Round(j, 2);
            model.VehicleWeightMax = Math.Round(j * WeightMaxFactor, 2);
            model.ChassisNumber = Last6Chassis(model.ChassisNumber);
            model.TrailerChassisNumber = Last6Chassis(model.TrailerChassisNumber);
            if (!string.IsNullOrWhiteSpace(model.TrailerNumber))
                model.TrailerNumber = NormalizePlate(model.TrailerNumber);
            // Giữ InspectionDate = hạn xe nếu chưa có (tương thích SP cũ)
            if (!model.InspectionDate.HasValue && model.ExpirationDate.HasValue)
                model.InspectionDate = model.ExpirationDate;
        }

        /// <summary>Tạo payload realtime sau khi đã ApplyEgJkFormula / lưu DB.</summary>
        public static InspectionRealtimePayload BuildRealtimePayload(Inspection model)
        {
            if (model == null) return null;
            var plate = NormalizePlate(model.VehicleNumber);
            return new InspectionRealtimePayload
            {
                InspectionId = model.Id,
                VehicleNumber = model.VehicleNumber ?? plate,
                PlateKey = plate,
                TrangThai = ResolveInspectionStatusCode(model.ExpirationDate),
                VehicleWeight = model.VehicleWeight,
                VehicleWeightMax = model.VehicleWeightMax,
                ExpirationDate = model.ExpirationDate
            };
        }

        public async Task<string> ExportExcel(InspectionSearchModel searchModel, string filePath)
        {
            try
            {
                var data = await _inspectionDAL.GetListInspection(searchModel) ?? new List<InspectionModel>();
                using (var package = new ExcelPackage())
                {
                    var ws = package.Workbook.Worksheets.Add("Dang kiem");
                    ws.Cells[1, 1].Value = ColStt;
                    ws.Cells[1, 2].Value = ColBienSo;
                    ws.Cells[1, 3].Value = ColSoKhungXe;
                    ws.Cells[1, 4].Value = ColNgayHetHanXe;
                    ws.Cells[1, 5].Value = ColKlcc;
                    ws.Cells[1, 6].Value = ColBienRoMooc;
                    ws.Cells[1, 7].Value = ColKlRoMooc;
                    ws.Cells[1, 8].Value = ColSoKhungRoMooc;
                    ws.Cells[1, 9].Value = ColNgayHetHanRoMooc;
                    using (var header = ws.Cells[1, 1, 1, 9])
                    {
                        header.Style.Font.Bold = true;
                    }

                    int row = 2;
                    int stt = 1;
                    foreach (var item in data)
                    {
                        ws.Cells[row, 1].Value = stt;
                        ws.Cells[row, 2].Value = item.VehicleNumber;
                        ws.Cells[row, 3].Value = item.ChassisNumber;
                        ws.Cells[row, 4].Value = item.ExpirationDate?.ToString("dd/MM/yyyy") ?? "";
                        ws.Cells[row, 5].Value = item.KlccWeight ?? item.VehicleWeight;
                        ws.Cells[row, 6].Value = item.TrailerNumber;
                        ws.Cells[row, 7].Value = item.TrailerWeight ?? 0;
                        ws.Cells[row, 8].Value = item.TrailerChassisNumber;
                        ws.Cells[row, 9].Value = item.TrailerExpirationDate?.ToString("dd/MM/yyyy") ?? "";
                        row++;
                        stt++;
                    }
                    ws.Cells[ws.Dimension.Address].AutoFitColumns();
                    package.SaveAs(new FileInfo(filePath));
                }
                return filePath;
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ExportExcel - InspectionRepository: " + ex);
                return null;
            }
        }

        public byte[] BuildImportTemplate()
        {
            using (var package = new ExcelPackage())
            {
                var ws = package.Workbook.Worksheets.Add("Dang kiem");
                ws.Cells[1, 1].Value = ColStt;
                ws.Cells[1, 2].Value = ColBienSo;
                ws.Cells[1, 3].Value = ColSoKhungXe;
                ws.Cells[1, 4].Value = ColNgayHetHanXe;
                ws.Cells[1, 5].Value = ColKlcc;
                ws.Cells[1, 6].Value = ColBienRoMooc;
                ws.Cells[1, 7].Value = ColKlRoMooc;
                ws.Cells[1, 8].Value = ColSoKhungRoMooc;
                ws.Cells[1, 9].Value = ColNgayHetHanRoMooc;
                using (var header = ws.Cells[1, 1, 1, 9])
                {
                    header.Style.Font.Bold = true;
                }
                // Xe tải không rơ mooc: G trống → J=E
                ws.Cells[2, 1].Value = 1;
                ws.Cells[2, 2].Value = "77C09589";
                ws.Cells[2, 3].Value = "AB1234";
                ws.Cells[2, 4].Value = "25/12/2027";
                ws.Cells[2, 5].Value = 7500;
                ws.Cells[2, 6].Value = "";
                ws.Cells[2, 7].Value = "";
                ws.Cells[2, 8].Value = "";
                ws.Cells[2, 9].Value = "";
                // Xe cont có rơ mooc: J=E−G
                ws.Cells[3, 1].Value = 2;
                ws.Cells[3, 2].Value = "47H01007";
                ws.Cells[3, 3].Value = "CD5678";
                ws.Cells[3, 4].Value = "17/12/2026";
                ws.Cells[3, 5].Value = 39500;
                ws.Cells[3, 6].Value = "47RM00782";
                ws.Cells[3, 7].Value = 8250;
                ws.Cells[3, 8].Value = "EF9012";
                ws.Cells[3, 9].Value = "25/10/2027";
                ws.Cells[1, 1, 3, 9].AutoFitColumns();
                return package.GetAsByteArray();
            }
        }

        public async Task<InspectionImportResult> ImportExcel(Stream stream, decimal weightMaxRatio)
        {
            var result = new InspectionImportResult();
            _ = weightMaxRatio;
            try
            {
                using (var package = new ExcelPackage(stream))
                {
                    var sheet = package.Workbook.Worksheets.FirstOrDefault();
                    if (sheet == null || sheet.Dimension == null)
                    {
                        result.Errors.Add("File Excel không có dữ liệu.");
                        return result;
                    }

                    int lastCol = sheet.Dimension.End.Column;
                    var headers = ReadHeaderMap(sheet, lastCol);
                    int colStt = Col(headers, "stt");
                    int colBienSo = Col(headers, "biensoxe");
                    int colSoKhungXe = Col(headers, "sokhungxe6kytu", "sokhung6kytu", "sokhungxe", "sokhung");
                    int colHetHanXe = Col(headers, "ngayhethandangkiemxe", "ngayhethandangkiem");
                    int colKlcc = Col(headers, "klccxetaihoacklkeotheo", "klccxetai", "klkeotheo", "trongluongxetheodangkiemkg");
                    int colBienRoMooc = Col(headers, "biensoromooc");
                    int colKlRoMooc = Col(headers, "klbanthanromooc", "klromooc");
                    int colSoKhungRm = Col(headers, "sokhungromooc6kytu", "sokhungromooc");
                    int colHetHanRm = Col(headers, "ngayhethandangkiemromooc");
                    int colNgayDkLegacy = Col(headers, "ngaydangkiem");

                    var missing = new List<string>();
                    if (colStt == 0) missing.Add(ColStt);
                    if (colBienSo == 0) missing.Add(ColBienSo);
                    if (colHetHanXe == 0) missing.Add(ColNgayHetHanXe);
                    if (colKlcc == 0) missing.Add(ColKlcc);
                    if (missing.Count > 0)
                    {
                        result.Errors.Add("File không đúng template. Hàng 1 bắt buộc: "
                            + $"{ColStt}, {ColBienSo}, {ColSoKhungXe}, {ColNgayHetHanXe}, {ColKlcc}, "
                            + $"{ColBienRoMooc}, {ColKlRoMooc}, {ColSoKhungRoMooc}, {ColNgayHetHanRoMooc}. "
                            + "J/K không import (tự tính). Cột thiếu: " + string.Join(", ", missing));
                        return result;
                    }

                    int lastRow = sheet.Dimension.End.Row;
                    var rows = new List<Inspection>();
                    for (int row = 2; row <= lastRow; row++)
                    {
                        if (IsEmptyRow(sheet, row, lastCol)) continue;

                        var plate = NormalizePlate(CellText(sheet, row, colBienSo));
                        var rowErrors = new List<string>();
                        if (string.IsNullOrEmpty(plate))
                            rowErrors.Add("thiếu " + ColBienSo);

                        if (!TryParseExcelDate(sheet.Cells[row, colHetHanXe].Value, out var expirationDate))
                            rowErrors.Add(ColNgayHetHanXe + " không hợp lệ (dd/MM/yyyy)");

                        if (!TryParseDecimal(sheet.Cells[row, colKlcc].Value, out var klcc) || klcc < 0)
                            rowErrors.Add(ColKlcc + " phải là số ≥ 0");

                        decimal trailerW = 0;
                        var trailerWRaw = colKlRoMooc > 0 ? sheet.Cells[row, colKlRoMooc].Value : null;
                        if (trailerWRaw != null && !string.IsNullOrWhiteSpace(trailerWRaw.ToString()))
                        {
                            if (!TryParseDecimal(trailerWRaw, out trailerW) || trailerW < 0)
                                rowErrors.Add(ColKlRoMooc + " phải là số ≥ 0");
                        }

                        DateTime? trailerExp = null;
                        if (colHetHanRm > 0)
                        {
                            var rawRmExp = sheet.Cells[row, colHetHanRm].Value;
                            if (rawRmExp != null && !string.IsNullOrWhiteSpace(rawRmExp.ToString()))
                            {
                                if (!TryParseExcelDate(rawRmExp, out var te))
                                    rowErrors.Add(ColNgayHetHanRoMooc + " không hợp lệ (dd/MM/yyyy)");
                                else
                                    trailerExp = te;
                            }
                        }

                        DateTime inspectionDate = expirationDate;
                        if (colNgayDkLegacy > 0 && TryParseExcelDate(sheet.Cells[row, colNgayDkLegacy].Value, out var dk))
                            inspectionDate = dk;

                        if (rowErrors.Count > 0)
                        {
                            result.Errors.Add($"Dòng {row}: {string.Join("; ", rowErrors)}.");
                            continue;
                        }

                        var model = new Inspection
                        {
                            VehicleNumber = plate,
                            ChassisNumber = colSoKhungXe > 0 ? CellText(sheet, row, colSoKhungXe) : null,
                            ExpirationDate = expirationDate,
                            InspectionDate = inspectionDate,
                            KlccWeight = klcc,
                            TrailerNumber = colBienRoMooc > 0 ? CellText(sheet, row, colBienRoMooc) : null,
                            TrailerWeight = trailerW,
                            TrailerChassisNumber = colSoKhungRm > 0 ? CellText(sheet, row, colSoKhungRm) : null,
                            TrailerExpirationDate = trailerExp
                        };
                        ApplyEgJkFormula(model);
                        model.Id = row;
                        rows.Add(model);
                    }

                    if (result.Errors.Count > 0) return result;
                    if (rows.Count == 0)
                    {
                        result.Errors.Add("File không có dòng dữ liệu (dữ liệu bắt đầu từ hàng 2).");
                        return result;
                    }

                    foreach (var item in rows)
                    {
                        var excelRow = item.Id;
                        item.Id = 0;
                        var existing = await _inspectionDAL.CheckVehicleNumber(item.VehicleNumber);
                        if (existing != null)
                        {
                            existing.VehicleNumber = item.VehicleNumber;
                            existing.InspectionDate = item.InspectionDate;
                            existing.ExpirationDate = item.ExpirationDate;
                            existing.ChassisNumber = item.ChassisNumber;
                            existing.TrailerNumber = item.TrailerNumber;
                            existing.TrailerWeight = item.TrailerWeight;
                            existing.KlccWeight = item.KlccWeight;
                            existing.VehicleWeight = item.VehicleWeight;
                            existing.VehicleWeightMax = item.VehicleWeightMax;
                            existing.TrailerChassisNumber = item.TrailerChassisNumber;
                            existing.TrailerExpirationDate = item.TrailerExpirationDate;
                            var updated = await _inspectionDAL.UpdateInspection(existing);
                            if (updated > 0)
                            {
                                result.Updated++;
                                result.UpdatedPlates.Add(item.VehicleNumber);
                                result.TouchedPlates.Add(item.VehicleNumber);
                            }
                            else
                                result.Errors.Add($"Dòng {excelRow}: không cập nhật được biển {item.VehicleNumber}.");
                        }
                        else
                        {
                            var inserted = await _inspectionDAL.InsertInspection(item);
                            if (inserted > 0)
                            {
                                result.Inserted++;
                                result.InsertedPlates.Add(item.VehicleNumber);
                                result.TouchedPlates.Add(item.VehicleNumber);
                            }
                            else
                                result.Errors.Add($"Dòng {excelRow}: không thêm được biển {item.VehicleNumber}.");
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ImportExcel - InspectionRepository: " + ex);
                result.Errors.Add("Không đọc được file. Dùng Excel .xlsx, hàng 1 đúng template, không khóa mật khẩu.");
            }
            return result;
        }

        public static string NormalizePlate(string value)
        {
            if (string.IsNullOrWhiteSpace(value)) return "";
            var chars = value.ToUpperInvariant().Where(ch => char.IsLetterOrDigit(ch) || ch == '/').ToArray();
            return new string(chars);
        }

        private static Dictionary<string, int> ReadHeaderMap(ExcelWorksheet sheet, int lastCol)
        {
            var headers = new Dictionary<string, int>(StringComparer.Ordinal);
            for (int col = 1; col <= lastCol; col++)
            {
                var key = NormalizeHeader(sheet.Cells[1, col].Text);
                if (key.Length > 0 && !headers.ContainsKey(key))
                    headers[key] = col;
            }
            return headers;
        }

        private static int Col(Dictionary<string, int> headers, params string[] keys)
        {
            foreach (var key in keys)
            {
                if (headers.TryGetValue(key, out var col)) return col;
            }
            return 0;
        }

        private static string NormalizeHeader(string text)
        {
            if (string.IsNullOrWhiteSpace(text)) return "";
            var builder = new StringBuilder(text.Length);
            foreach (var ch in text)
            {
                if (char.IsLetterOrDigit(ch))
                    builder.Append(char.ToLowerInvariant(ch));
            }
            return builder.ToString();
        }

        private static string CellText(ExcelWorksheet sheet, int row, int col)
        {
            return sheet.Cells[row, col].Text?.Trim() ?? "";
        }

        private static bool IsEmptyRow(ExcelWorksheet sheet, int row, int lastCol)
        {
            for (int c = 1; c <= lastCol; c++)
            {
                var v = sheet.Cells[row, c].Value;
                if (v != null && !string.IsNullOrWhiteSpace(v.ToString()))
                    return false;
            }
            return true;
        }

        private static bool TryParseDecimal(object value, out decimal number)
        {
            number = 0;
            if (value == null) return false;
            if (value is double d) { number = Convert.ToDecimal(d); return true; }
            if (value is decimal dec) { number = dec; return true; }
            if (value is int i) { number = i; return true; }
            var text = value.ToString().Trim().Replace(",", "");
            return decimal.TryParse(text, NumberStyles.Any, CultureInfo.InvariantCulture, out number)
                || decimal.TryParse(text, NumberStyles.Any, CultureInfo.GetCultureInfo("vi-VN"), out number);
        }

        private static bool TryParseExcelDate(object value, out DateTime date)
        {
            date = default;
            if (value == null) return false;
            if (value is DateTime dt) { date = dt.Date; return true; }
            if (value is double oa)
            {
                try { date = DateTime.FromOADate(oa).Date; return true; }
                catch { return false; }
            }
            var text = value.ToString().Trim();
            string[] formats = { "dd/MM/yyyy", "d/M/yyyy", "yyyy-MM-dd", "dd-MM-yyyy" };
            return DateTime.TryParseExact(text, formats, CultureInfo.InvariantCulture, DateTimeStyles.None, out date)
                || DateTime.TryParse(text, CultureInfo.GetCultureInfo("vi-VN"), DateTimeStyles.None, out date);
        }
    }
}
