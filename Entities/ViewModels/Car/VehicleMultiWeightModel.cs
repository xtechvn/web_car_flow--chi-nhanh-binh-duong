using System;

namespace Entities.ViewModels.Car
{
    /// <summary>
    /// B6 multi-line cân: WeightKind 1=Out, 2=Repete, 3=Xe tải.
    /// </summary>
    public class VehicleMultiWeightModel
    {
        public const byte KindOut = 1;
        public const byte KindRepeat = 2;
        public const byte KindTruck = 3;

        public long Id { get; set; }
        public int VehicleInspectionId { get; set; }
        public byte WeightKind { get; set; }
        public int LineNo { get; set; }
        public decimal Weight { get; set; }
        public DateTime? CreatedDate { get; set; }
        public DateTime? UpdatedDate { get; set; }
        /// <summary>Tổng parent sau Insert/Update/Delete (không lưu DB).</summary>
        public decimal ParentSum { get; set; }
        public string WeightText => Weight.ToString("#,##0.###", System.Globalization.CultureInfo.InvariantCulture);
    }
}
