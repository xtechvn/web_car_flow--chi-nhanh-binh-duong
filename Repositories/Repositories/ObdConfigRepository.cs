using DAL;
using Entities.ConfigModels;
using Entities.ViewModels.Car;
using Entities.ViewModels.ObdConfig;
using Microsoft.Extensions.Options;
using OfficeOpenXml;
using Repositories.IRepositories;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Utilities;

namespace Repositories.Repositories
{
    public class ObdConfigRepository : IObdConfigRepository
    {
        public const int IMPORT_MAX_ROWS = 10000;
        private const int MAX_ERRORS_SHOWN = 50;
        private const string HEADER_DELIVERY = "delivery";
        private const string HEADER_NET_WEIGHT = "netweight";
        private const string HEADER_LOADING_DATE = "loadingdate";
        private const string HEADER_SHIP_TO_PARTY = "shiptoparty";
        private const string HEADER_SHIP_TO_NAME = "nameshiptoparty";
        private const string HEADER_MATERIAL = "material";
        private const string HEADER_ITEM_DESC = "itemdescription";
        private const string HEADER_DELIVERY_QTY = "deliveryquantity";
        private const string HEADER_BATCH = "batch";
        private const string HEADER_TOTAL_WEIGHT = "totalweight";
        private const string HEADER_PURCHASING_DOC = "purchasingdocument";
        private const string HEADER_CREATED_BY = "createdby";
        private const string HEADER_SHIPPING_POINT = "shippingpointreceivingpt";
        private const string HEADER_GOODS_STS = "goodsmovementsts";
        private const string HEADER_ACT_GDS_DATE = "actgdsmvmntdate";

        private readonly ObdConfigDAL _obdConfigDAL;

        public ObdConfigRepository(IOptions<DataBaseConfig> dataBaseConfig)
        {
            _obdConfigDAL = new ObdConfigDAL(dataBaseConfig.Value.SqlServer.ConnectionString);
        }

        public async Task<DateTime> GetBusinessDate()
        {
            // #14: ngày OBD = ngày dương lịch, reset 0h. Fallback nếu SQL chưa ALTER function.
            var date = await _obdConfigDAL.GetBusinessDate();
            var today = DateTime.Today;
            if (!date.HasValue) return today;
            return date.Value.Date > today ? today : date.Value.Date;
        }

        public ObdConfigImportResult ReadImportFile(Stream stream)
        {
            var result = new ObdConfigImportResult();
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

                    int lastRow = sheet.Dimension.End.Row;
                    int lastCol = sheet.Dimension.End.Column;
                    var headers = ReadHeaderMap(sheet, lastCol);
                    int colDelivery = Col(headers, HEADER_DELIVERY);
                    int colNetWeight = Col(headers, HEADER_NET_WEIGHT);

                    if (colDelivery == 0 || colNetWeight == 0)
                    {
                        var missing = new List<string>();
                        if (colDelivery == 0) missing.Add("Delivery");
                        if (colNetWeight == 0) missing.Add("Net Weight");
                        result.Errors.Add($"Không tìm thấy cột {string.Join(", ", missing)} ở hàng đầu tiên. "
                            + "Hàng 1 phải có \"Delivery\" và \"Net Weight\". Các cột SAP còn lại (Loading Date, Ship-to Party, Material, ...) sẽ được lưu nếu có.");
                        return result;
                    }

                    int colFileLoadingDate = Col(headers, HEADER_LOADING_DATE);
                    int colShipToParty = Col(headers, HEADER_SHIP_TO_PARTY);
                    int colShipToName = Col(headers, HEADER_SHIP_TO_NAME);
                    int colMaterial = Col(headers, HEADER_MATERIAL);
                    int colItemDesc = Col(headers, HEADER_ITEM_DESC);
                    int colDeliveryQty = Col(headers, HEADER_DELIVERY_QTY);
                    int colBatch = Col(headers, HEADER_BATCH);
                    int colTotalWeight = Col(headers, HEADER_TOTAL_WEIGHT);
                    int colPurchasingDoc = Col(headers, HEADER_PURCHASING_DOC);
                    int colCreatedBy = Col(headers, HEADER_CREATED_BY);
                    int colShippingPoint = Col(headers, HEADER_SHIPPING_POINT, "shippingpoint");
                    int colGoodsSts = Col(headers, HEADER_GOODS_STS);
                    int colActGdsDate = Col(headers, HEADER_ACT_GDS_DATE);

                    int errorCount = 0;
                    for (int row = 2; row <= lastRow; row++)
                    {
                        var deliveryValue = sheet.Cells[row, colDelivery].Value;
                        var netWeightValue = sheet.Cells[row, colNetWeight].Value;
                        bool deliveryEmpty = IsEmptyCell(deliveryValue);
                        bool netWeightEmpty = IsEmptyCell(netWeightValue);
                        if (deliveryEmpty && netWeightEmpty && IsEmptyRow(sheet, row, lastCol, colDelivery, colNetWeight))
                            continue;

                        var rowErrors = new List<string>();
                        long delivery = 0;
                        decimal netWeight = 0;

                        if (deliveryEmpty)
                            rowErrors.Add("Delivery đang trống");
                        else if (!ObdValueParser.TryParseDelivery(deliveryValue, out delivery))
                            rowErrors.Add($"Delivery \"{deliveryValue}\" không hợp lệ (chỉ gồm chữ số, tối đa {ObdValueParser.DELIVERY_MAX_LENGTH} số)");

                        if (netWeightEmpty)
                            rowErrors.Add("Net Weight đang trống");
                        else if (!ObdValueParser.TryParseNetWeight(netWeightValue, out netWeight))
                            rowErrors.Add($"Net Weight \"{netWeightValue}\" không hợp lệ (phải là số không âm)");

                        if (!ObdValueParser.TryParseExcelDate(CellValue(sheet, row, colFileLoadingDate), out var fileLoadingDate))
                            rowErrors.Add("Loading Date không hợp lệ");
                        if (!ObdValueParser.TryParseOptionalDecimal(CellValue(sheet, row, colDeliveryQty), out var deliveryQty))
                            rowErrors.Add("Delivery Quantity không hợp lệ (phải là số không âm)");
                        if (!ObdValueParser.TryParseOptionalDecimal(CellValue(sheet, row, colTotalWeight), out var totalWeight))
                            rowErrors.Add("Total Weight không hợp lệ (phải là số không âm)");
                        if (!ObdValueParser.TryParseExcelDate(CellValue(sheet, row, colActGdsDate), out var actGdsDate))
                            rowErrors.Add("Act. Gds Mvmnt Date không hợp lệ");

                        if (rowErrors.Count > 0)
                        {
                            errorCount++;
                            if (errorCount <= MAX_ERRORS_SHOWN)
                                result.Errors.Add($"Dòng {row}: {string.Join("; ", rowErrors)}.");
                            continue;
                        }

                        result.Rows.Add(new ObdConfigImportRow
                        {
                            RowNumber = row,
                            Delivery = delivery,
                            NetWeight = netWeight,
                            FileLoadingDate = fileLoadingDate,
                            ShipToParty = ReadCellText(sheet, row, colShipToParty, 50),
                            ShipToPartyName = ReadCellText(sheet, row, colShipToName, 200),
                            Material = ReadCellText(sheet, row, colMaterial, 50),
                            ItemDescription = ReadCellText(sheet, row, colItemDesc, 500),
                            DeliveryQuantity = deliveryQty,
                            Batch = ReadCellText(sheet, row, colBatch, 50),
                            TotalWeight = totalWeight,
                            PurchasingDocument = ReadCellText(sheet, row, colPurchasingDoc, 50),
                            FileCreatedBy = ReadCellText(sheet, row, colCreatedBy, 50),
                            ShippingPoint = ReadCellText(sheet, row, colShippingPoint, 50),
                            GoodsMovementSts = ReadCellText(sheet, row, colGoodsSts, 20),
                            ActualGoodsMovementDate = actGdsDate
                        });
                    }

                    if (errorCount > MAX_ERRORS_SHOWN)
                        result.Errors.Add($"... và {errorCount - MAX_ERRORS_SHOWN} dòng lỗi khác.");

                    int totalRows = result.Rows.Count + errorCount;
                    if (totalRows == 0)
                        result.Errors.Add("File Excel không có dòng dữ liệu nào (dữ liệu phải bắt đầu từ hàng 2).");
                    else if (totalRows > IMPORT_MAX_ROWS)
                        result.Errors.Insert(0, $"File có {totalRows:N0} dòng dữ liệu, vượt quá giới hạn {IMPORT_MAX_ROWS:N0} dòng. Vui lòng tách thành nhiều file.");
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("ReadImportFile - ObdConfigRepository: " + ex);
                result.Errors.Add("Không đọc được file. Vui lòng kiểm tra file đúng định dạng Excel .xlsx và không bị khóa mật khẩu.");
            }
            return result;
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

        private static bool IsEmptyCell(object value)
        {
            return value == null || string.IsNullOrWhiteSpace(value.ToString());
        }

        private static bool IsEmptyRow(ExcelWorksheet sheet, int row, int lastCol, int colDelivery, int colNetWeight)
        {
            for (int col = 1; col <= lastCol; col++)
            {
                if (col == colDelivery || col == colNetWeight) continue;
                if (!IsEmptyCell(sheet.Cells[row, col].Value)) return false;
            }
            return true;
        }

        private static object CellValue(ExcelWorksheet sheet, int row, int col)
        {
            return col <= 0 ? null : sheet.Cells[row, col].Value;
        }

        private static string ReadCellText(ExcelWorksheet sheet, int row, int col, int maxLen)
        {
            if (col <= 0) return null;
            var value = sheet.Cells[row, col].Value;
            if (value == null) return null;

            string text;
            if (value is double number)
            {
                text = number == Math.Floor(number) && number >= 0 && number < 1e18
                    ? ((long)number).ToString(CultureInfo.InvariantCulture)
                    : number.ToString(CultureInfo.InvariantCulture);
            }
            else
            {
                text = (value.ToString() ?? "").Trim();
            }

            if (text.Length == 0) return null;
            return text.Length > maxLen ? text.Substring(0, maxLen) : text;
        }

        public async Task<ObdConfigSaveResult> InsertFromExcel(List<ObdConfigImportRow> rows, int userId, string fileName)
        {
            try
            {
                return await _obdConfigDAL.InsertFromExcel(rows, userId, fileName);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("InsertFromExcel - ObdConfigRepository: " + ex);
            }
            return null;
        }

        public async Task<ObdConfigSaveResult> Insert(long delivery, decimal netWeight, int userId)
        {
            try
            {
                return await _obdConfigDAL.Insert(delivery, netWeight, userId);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("Insert - ObdConfigRepository: " + ex);
            }
            return null;
        }

        public async Task<ObdConfigSaveResult> UpdateDelivery(long obdId, long delivery, int userId)
        {
            try
            {
                return await _obdConfigDAL.UpdateDelivery(obdId, delivery, userId);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateDelivery - ObdConfigRepository: " + ex);
            }
            return null;
        }

        public async Task<List<ObdConfigVersionModel>> GetListVersion(DateTime loadingDate)
        {
            try
            {
                return await _obdConfigDAL.GetListVersion(loadingDate);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetListVersion - ObdConfigRepository: " + ex);
            }
            return new List<ObdConfigVersionModel>();
        }

        public async Task<List<ObdConfigModel>> GetList(DateTime loadingDate, int version, string delivery, int pageIndex, int pageSize)
        {
            try
            {
                return await _obdConfigDAL.GetList(loadingDate, version, delivery, pageIndex, pageSize);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetList - ObdConfigRepository: " + ex);
            }
            return new List<ObdConfigModel>();
        }

        public ObdConfigHistoryModel GetHistory(long obdId)
        {
            try
            {
                var detail = _obdConfigDAL.GetById(obdId);
                if (detail == null) return null;
                return new ObdConfigHistoryModel
                {
                    Detail = detail,
                    Logs = _obdConfigDAL.GetListLog(obdId)
                };
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetHistory - ObdConfigRepository: " + ex);
            }
            return null;
        }

        public async Task<List<ObdSuggestItem>> SuggestLatest(string keyword, int top = 20, int? excludeVehicleInspectionId = null)
        {
            try
            {
                return await _obdConfigDAL.SuggestLatest(keyword, top, excludeVehicleInspectionId);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("SuggestLatest - ObdConfigRepository: " + ex);
            }
            return new List<ObdSuggestItem>();
        }

        public async Task<List<VehicleInspectionObdModel>> GetByVehicleIds(IEnumerable<int> vehicleIds)
        {
            try
            {
                return await _obdConfigDAL.GetByVehicleIds(vehicleIds);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetByVehicleIds - ObdConfigRepository: " + ex);
            }
            return new List<VehicleInspectionObdModel>();
        }

        public async Task<VehicleInspectionObdSaveResult> AttachToVehicle(int vehicleInspectionId, long obdId, int userId)
        {
            try
            {
                return await _obdConfigDAL.AttachToVehicle(vehicleInspectionId, obdId, userId);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("AttachToVehicle - ObdConfigRepository: " + ex);
            }
            return null;
        }

        public async Task<VehicleInspectionObdSaveResult> DetachFromVehicle(int vehicleInspectionId, long obdId)
        {
            try
            {
                return await _obdConfigDAL.DetachFromVehicle(vehicleInspectionId, obdId);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("DetachFromVehicle - ObdConfigRepository: " + ex);
            }
            return null;
        }
    }
}
