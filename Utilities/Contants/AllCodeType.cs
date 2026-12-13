namespace Utilities.Contants
{
    public class AllCodeType
    {
        public static string VEHICLE_STATUS = "VEHICLE_STATUS";//1
        public static string LOAD_TYPE = "LOAD_TYPE";//2
        public static string VEHICLEWEIGHING_TYPE = "VEHICLEWEIGHING_TYPE";//3
        public static string TROUGH_TYPE = "TROUGH_TYPE";//4
        public static string VEHICLETROUG_HWEIGHT = "VEHICLETROUG_HWEIGHT";//5
        public static string VEHICLETROUGH_STATUS = "VEHICLETROUGH_STATUS";//6
        public static string VEHICLEWEIGHINGSTATUS = "VEHICLEWEIGHINGSTATUS";//7
        public static string LOADINGSTATUS = "LOADINGSTATUS";//8
        public static string VEHICLEWEIGHEDSTATUS = "VEHICLEWEIGHEDSTATUS";//8
        public static string BRANCH_CODE = "BRANCH_CODE";
        public static string Loading_Type = "Loading_Type";
        public static string TIME_RESET = "TIME_RESET";
        /// <summary>Hệ số nhân trọng lượng đăng kiểm → trọng lượng tối đa (Description = "1.1").</summary>
        public static string VEHICLE_WEIGHT_MAX_RATIO = "VEHICLE_WEIGHT_MAX_RATIO";
        /// <summary>Format hiển thị ngày: Description = dd/MM/yyyy | dd/MM/yy.</summary>
        public static string DATE_DISPLAY_FORMAT = "DATE_DISPLAY_FORMAT";
        public static string Rank_Type = "Rank_Type";
        /// <summary>Loại hàng cân đầu vào: Hàng bao / Hàng xá.</summary>
        public static string GOODS_TYPE = "GOODS_TYPE";
        /// <summary>Phân loại chênh lệch cân ra: Dư hàng, Xe chất dồn đầu, ...</summary>
        public static string DIFF_CLASSIFY = "DIFF_CLASSIFY";
        /// <summary>URL audio cố định "số 1"…"số 8" (CodeValue = số máng, Description = URL).</summary>
        public static string TROUGH_AUDIO = "TROUGH_AUDIO";
    }

    /// <summary>audio_type khi upload / audio_more.</summary>
    public static class VehicleAudioTypes
    {
        public const int Scale = 1;
        public const int Trough = 2;
    }
   
}
