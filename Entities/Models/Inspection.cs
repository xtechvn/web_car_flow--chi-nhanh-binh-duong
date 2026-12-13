using System;

namespace Entities.Models
{
    public partial class Inspection
    {
        public int Id { get; set; }
        public string VehicleNumber { get; set; }
        /// <summary>Ngày hết hạn ĐK xe tải/cont (cột D — dùng cho trạng thái).</summary>
        public DateTime? ExpirationDate { get; set; }
        /// <summary>J — khối lượng chuyên chở (tính từ E/G).</summary>
        public decimal? VehicleWeight { get; set; }
        public DateTime? InspectionDate { get; set; }
        /// <summary>K — khối lượng tối đa cho phép (J × 1.097).</summary>
        public decimal? VehicleWeightMax { get; set; }
        /// <summary>Số khung xe tải/cont — 6 ký tự cuối.</summary>
        public string ChassisNumber { get; set; }
        /// <summary>Biển số rơ mooc (nếu có).</summary>
        public string TrailerNumber { get; set; }
        /// <summary>G — KL bản thân rơ mooc (0 nếu không có).</summary>
        public decimal? TrailerWeight { get; set; }
        /// <summary>E — KLCC xe tải / KL kéo theo xe cont.</summary>
        public decimal? KlccWeight { get; set; }
        /// <summary>Số khung rơ mooc — 6 ký tự cuối.</summary>
        public string TrailerChassisNumber { get; set; }
        /// <summary>Ngày hết hạn ĐK rơ mooc.</summary>
        public DateTime? TrailerExpirationDate { get; set; }
    }
}
