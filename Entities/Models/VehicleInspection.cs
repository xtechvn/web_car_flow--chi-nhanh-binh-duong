using System;
using System.Collections.Generic;

namespace Entities.Models
{
    public partial class VehicleInspection
    {
        public int Id { get; set; }
        public int? RecordNumber { get; set; }
        /// <summary>#19: TT Đăng tài — số tăng dần khi vào B2, không reset khi chuyển xuống.</summary>
        public int? LoadingOrder { get; set; }
        public string CustomerName { get; set; }
        public string VehicleNumber { get; set; }
        public DateTime? RegisterDateOnline { get; set; }
        public string DriverName { get; set; }
        public string LicenseNumber { get; set; }
        public string PhoneNumber { get; set; }
        public string VehicleLoad { get; set; }
        public int? VehicleStatus { get; set; }
        public int? LoadType { get; set; }
        public DateTime? IssueCreateDate { get; set; }
        public DateTime? IssueUpdatedDate { get; set; }
        public int? VehicleWeighingType { get; set; }
        public DateTime? VehicleWeighingTimeComeIn { get; set; }
        public DateTime? VehicleWeighingTimeComeOut { get; set; }
        public DateTime? VehicleWeighingTimeComplete { get; set; }
        public int? TroughType { get; set; }
        public DateTime? VehicleTroughTimeComeIn { get; set; }
        public DateTime? VehicleTroughTimeComeOut { get; set; }
        public decimal? VehicleTroughWeight { get; set; }
        public int? VehicleTroughStatus { get; set; }
        public int? CreatedBy { get; set; }
        public DateTime? CreatedDate { get; set; }
        public int? UpdatedBy { get; set; }
        public DateTime? UpdatedDate { get; set; }
        public int? VehicleWeighingStatus { get; set; }
        public int? LoadingStatus { get; set; }
        public int? VehicleWeighedstatus { get; set; }
        public DateTime? TimeCallVehicleTroughTimeComeIn { get; set; }
        public string AudioPath { get; set; }
        /// <summary>Audio gọi vào máng (B5): "Xin mời xe biển số … di chuyển vào máng".</summary>
        public string AudioPathMang { get; set; }
        public string Note { get; set; }
        public DateTime? VehicleArrivalDate { get; set; }
        public int? LoadingType { get; set; }
        public DateTime? ProcessingIsLoadingDate { get; set; }
        public decimal? VehicleLoadTaken { get; set; }
        public string ProtectNotes { get; set; }
        public int? Rank { get; set; }
        public string CSNotes { get; set; }
        /// <summary>Ghi chú CS nội bộ — tách với CSNotes (CS ghi chú).</summary>
        public string CSInternalNotes { get; set; }
        public decimal? VehicleWeightIn { get; set; }
        public decimal? VehicleWeightOut { get; set; }
        /// <summary>Bug 38: Net cân Repete (B6) — dùng duyệt cân xe hàng xá.</summary>
        public decimal? NetWeightRepeat { get; set; }
        /// <summary>Bug 38: Net cân xe tải (B6) — dùng duyệt cân xe hàng xá.</summary>
        public decimal? NetWeightTruck { get; set; }
        /// <summary>Loại hàng: AllCode GOODS_TYPE (0 Hàng bao, 1 Hàng xá).</summary>
        public int? GoodsType { get; set; }
        /// <summary>Phân loại chênh lệch: AllCode DIFF_CLASSIFY.</summary>
        public int? DiffClassify { get; set; }
        /// <summary>Tên kiểm đếm tại máng xuất (#20).</summary>
        public string CheckerName { get; set; }
        /// <summary>Xe nâng chạy xe tại máng xuất (#20).</summary>
        public string ForkliftName { get; set; }
    }
}
