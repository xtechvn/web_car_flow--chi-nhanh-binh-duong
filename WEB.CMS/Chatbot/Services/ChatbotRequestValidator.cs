using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Services
{
    /// <summary>Validation thuần — dễ unit test, trả lỗi tiếng Việt rõ ràng.</summary>
    public static class ChatbotRequestValidator
    {
        /// <summary>Các type UpdateStatus được chatbot phép ghi (core flow, không gồm máng phức tạp).</summary>
        public static readonly HashSet<int> AllowedWriteStatusTypes = new() { 1, 2, 3, 7, 8, 9 };

        public static List<string> ValidateSearch(ChatbotVehicleSearchRequest? request)
        {
            var errors = new List<string>();
            if (request == null)
            {
                errors.Add("Thiếu tham số tìm kiếm");
                return errors;
            }

            if (request.Page < 1) errors.Add("Page phải >= 1");
            if (request.PageSize < 1) errors.Add("PageSize phải >= 1");

            if (!string.IsNullOrWhiteSpace(request.Stage))
            {
                var stage = request.Stage.Trim().ToLowerInvariant();
                if (!ChatbotVehicleMapper.StageLabels.ContainsKey(stage) && stage != "all")
                {
                    errors.Add("Stage không hợp lệ. Dùng: registered, factory, processing, call_scale, weighed_in, trough, weighed_out, all");
                }
            }

            if (request.FromDate.HasValue && request.ToDate.HasValue && request.FromDate > request.ToDate)
            {
                errors.Add("FromDate phải <= ToDate");
            }

            if (request.FromDate.HasValue && request.ToDate.HasValue)
            {
                var span = request.ToDate.Value.Date - request.FromDate.Value.Date;
                if (span.TotalDays > 31)
                    errors.Add("Khoảng FromDate–ToDate tối đa 31 ngày");
            }

            return errors;
        }

        public static List<string> ValidateRegister(ChatbotRegisterVehicleRequest? request)
        {
            var errors = new List<string>();
            if (request == null)
            {
                errors.Add("Body rỗng");
                return errors;
            }

            if (string.IsNullOrWhiteSpace(request.PlateNumber))
                errors.Add("Thiếu biển số (PlateNumber)");
            else if (request.PlateNumber.Trim().Length > 20)
                errors.Add("PlateNumber tối đa 20 ký tự");

            if (request.QueueNumber <= 0)
                errors.Add("QueueNumber phải > 0");

            return errors;
        }

        public static List<string> ValidateUpdateStatus(ChatbotUpdateStatusRequest? request)
        {
            var errors = new List<string>();
            if (request == null)
            {
                errors.Add("Body rỗng");
                return errors;
            }

            if (!AllowedWriteStatusTypes.Contains(request.Type))
            {
                errors.Add(
                    "Type không được chatbot hỗ trợ ghi. Cho phép: " +
                    "1 (B1 đến NM), 2 (B2 LoadType), 8 (B2 hoàn tất TC), " +
                    "3 (B3 gọi cân), 9 (B4 cân vào), 7 (B6 cân ra). " +
                    "Thao tác máng (type 4/6) dùng UI CMS.");
            }

            if (request.Note != null && request.Note.Length > 500)
                errors.Add("Note tối đa 500 ký tự");

            if (request.Weight < 0)
                errors.Add("Weight không được âm");

            return errors;
        }

        public static List<string> ValidateNotes(ChatbotUpdateNotesRequest? request)
        {
            var errors = new List<string>();
            if (request == null)
            {
                errors.Add("Body rỗng");
                return errors;
            }

            if (request.ProtectNotes == null
                && request.CSNotes == null
                && request.CSInternalNotes == null
                && request.Note == null)
            {
                errors.Add("Cần ít nhất một trường ghi chú để cập nhật");
            }

            return errors;
        }

        public static List<string> ValidateLookupType(string? type)
        {
            var errors = new List<string>();
            if (string.IsNullOrWhiteSpace(type))
            {
                errors.Add("Thiếu type lookup");
                return errors;
            }

            var allowed = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
            {
                "VEHICLE_STATUS", "LOAD_TYPE", "VEHICLEWEIGHING_TYPE", "TROUGH_TYPE",
                "VEHICLETROUGH_STATUS", "VEHICLEWEIGHINGSTATUS", "LOADINGSTATUS",
                "VEHICLEWEIGHEDSTATUS", "Loading_Type", "Rank_Type", "GOODS_TYPE",
                "DIFF_CLASSIFY", "TIME_RESET"
            };

            if (!allowed.Contains(type.Trim()))
                errors.Add("Lookup type không hợp lệ: " + type);

            return errors;
        }
    }
}
