using System;

namespace Entities.ViewModels
{
    /// <summary>
    /// Payload SignalR khi đăng kiểm thay đổi — B1/B2/B4/B6 cập nhật tại chỗ (không F5).
    /// </summary>
    public class InspectionRealtimePayload
    {
        public int InspectionId { get; set; }
        public string VehicleNumber { get; set; }
        /// <summary>Biển chuẩn hóa (chữ/số) để so khớp FE.</summary>
        public string PlateKey { get; set; }
        /// <summary>1 Chưa có · 2 Còn hạn · 3 Sắp hết hạn · 4 Hết hạn.</summary>
        public int TrangThai { get; set; }
        public decimal? VehicleWeight { get; set; }
        public decimal? VehicleWeightMax { get; set; }
        public DateTime? ExpirationDate { get; set; }
    }
}
