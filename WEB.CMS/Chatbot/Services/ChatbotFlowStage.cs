using Utilities.Contants;
using WEB.CMS.Chatbot.Data;

namespace WEB.CMS.Chatbot.Services
{
    public static class ChatbotFlowStage
    {
        public static readonly IReadOnlyDictionary<string, string> LabelsVi =
            new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["registered"] = "Đăng ký online (chờ đến NM)",
                ["B1"] = "B1 — Đến nhà máy / bảo vệ",
                ["B2"] = "B2 — CS phân loại / hoàn tất TC",
                ["B3"] = "B3 — Gọi vào cân",
                ["B4"] = "B4 — Cân đầu vào",
                ["B5"] = "B5 — Máng xuất hàng",
                ["B6"] = "B6 — Cân ra",
                ["unknown"] = "Không xác định"
            };

        public static string ResolveFromFlags(
            int? vehicleStatus,
            int? loadingStatus,
            int? weighingType,
            int? weighedStatus,
            int? troughType,
            int? troughStatus,
            int? weighingOutStatus,
            DateTime? arrival,
            DateTime? processingDate,
            DateTime? weighingComeIn,
            DateTime? troughComeIn,
            int? loadType)
        {
            if (weighingOutStatus == (int)VehicleWeighingStatus.DA_Can_Ra
                || weighingOutStatus == (int)VehicleWeighingStatus.Quay_Lai_KT)
                return "B6";

            if (troughType != null
                || (troughStatus != null && troughStatus != (int)VehicleTroughStatus.Blank)
                || troughComeIn != null)
                return "B5";

            if (weighedStatus == (int)VehicleWeighedstatus.Da_Can_Xong_Dau_Cao)
                return "B4";

            if (weighingType == (int)VehicleWeighingType.DA_Vao_Can || weighingComeIn != null)
                return "B3";

            if (loadingStatus == (int)LoadingStatus.Da_HTTC
                || loadType != null
                || processingDate != null)
                return "B2";

            if (vehicleStatus == (int)VehicleStatus.Da_Den_NM
                || vehicleStatus == (int)VehicleStatus.Rac
                || arrival != null)
                return "B1";

            return "registered";
        }

        public static string Resolve(ChatbotDriverVehicleRow row) =>
            ResolveFromFlags(
                row.VehicleStatus,
                row.LoadingStatus,
                row.VehicleWeighingType,
                row.VehicleWeighedstatus,
                row.TroughType,
                row.VehicleTroughStatus,
                row.VehicleWeighingStatus,
                row.VehicleArrivalDate,
                row.ProcessingIsLoadingDate,
                row.VehicleWeighingTimeComeIn,
                row.VehicleTroughTimeComeIn,
                row.LoadType);

        public static string LabelVi(string stage) =>
            LabelsVi.TryGetValue(stage ?? "", out var label) ? label : stage;

        public static string ListKindLabelVi(string? listKind) =>
            string.Equals(listKind, "registered_online", StringComparison.OrdinalIgnoreCase)
                ? "Danh sách xe đăng ký online (sau cut-off)"
                : "Danh sách xe đến nhà máy";

        public static string InspectionStatusLabelVi(int status) => status switch
        {
            1 => "Chưa có",
            2 => "Còn hạn",
            3 => "Sắp hết hạn",
            4 => "Hết hạn",
            _ => "Không xác định"
        };

        public static string TroughStatusLabelVi(int? status) => status switch
        {
            0 => "Hoàn thành",
            1 => "Đã gọi",
            2 => "Bốc hàng",
            3 => "Blank",
            4 => "Bỏ lượt",
            5 => "Ngắt máng",
            _ => "Không xác định"
        };
    }
}
