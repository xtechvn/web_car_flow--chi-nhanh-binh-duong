using Entities.Models;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Entities.ViewModels.Car
{
    public class CartoFactoryModel: VehicleInspection
    {
        public string LoadTypeName { get; set; }
        public string VehicleStatusName { get; set; }
        public string VehicleWeighingTypeName { get; set; }
        public string TroughTypeName { get; set; }
        public string VehicleTroughStatusName { get; set; }
        public string VehicleWeighingStatusName { get; set; }
        public string LoadingStatusName { get; set; }
        public string VehicleWeighedstatusName { get; set; }
        public string AudioPath { get; set; }
        public string AudioPathMang { get; set; }
        public string Note { get; set; }
        public string LoadingTypeName { get; set; }
        public string FullName { get; set; }
        public int TrangThai { get; set; }
        public int InspectionId { get; set; } 
        public List<TroughWeight> ListTroughWeight { get; set; }
        public decimal VehicleWeightMax { get; set; }
        public string TroughTypes { get; set; }
        public decimal? TotalVehicleTroughWeight { get; set; }
        public decimal? NetWeight { get; set; }
        public int totalMinutes { get; set; }
        public string RankName { get; set; }
        public List<VehicleInspectionObdModel> ObdList { get; set; } = new List<VehicleInspectionObdModel>();
        public string ObdDeliveriesText { get; set; }
        public string GoodsTypeName { get; set; }
        public string DiffClassifyName { get; set; }
        /// <summary>Các lần cân SKU (Hàng xá). 1 xe — nhiều dòng.</summary>
        public List<VehicleWeighInSkuModel> WeighInSkuList { get; set; } = new List<VehicleWeighInSkuModel>();
        /// <summary>B6: multi Net cân đầu ra / Repete / xe tải.</summary>
        public List<VehicleMultiWeightModel> MultiWeightList { get; set; } = new List<VehicleMultiWeightModel>();
        public List<VehicleMultiWeightModel> WeighOutLines =>
            MultiWeightList?.Where(x => x.WeightKind == VehicleMultiWeightModel.KindOut).OrderBy(x => x.LineNo).ThenBy(x => x.Id).ToList()
            ?? new List<VehicleMultiWeightModel>();
        public List<VehicleMultiWeightModel> NetRepeatLines =>
            MultiWeightList?.Where(x => x.WeightKind == VehicleMultiWeightModel.KindRepeat).OrderBy(x => x.LineNo).ThenBy(x => x.Id).ToList()
            ?? new List<VehicleMultiWeightModel>();
        public List<VehicleMultiWeightModel> NetTruckLines =>
            MultiWeightList?.Where(x => x.WeightKind == VehicleMultiWeightModel.KindTruck).OrderBy(x => x.LineNo).ThenBy(x => x.Id).ToList()
            ?? new List<VehicleMultiWeightModel>();
        /// <summary>Σ NetWeight OBD gắn trên xe (tính ở UI/repo).</summary>
        public decimal ObdNetWeightTotal => ObdList != null ? ObdList.Sum(x => x.NetWeight) : 0m;
        /// <summary>Σ TotalWeight OBD (Excel). Null nếu chưa có dòng nào có TotalWeight.</summary>
        public decimal? ObdTotalWeightSum
        {
            get
            {
                if (ObdList == null || !ObdList.Any(x => x.TotalWeight.HasValue)) return null;
                return ObdList.Sum(x => x.TotalWeight ?? 0m);
            }
        }
        /// <summary>Tịnh bì lý thuyết = Σ TotalWeight − Σ NetWeight.</summary>
        public decimal? TheoreticalTare => ObdTotalWeightSum.HasValue ? ObdTotalWeightSum.Value - ObdNetWeightTotal : (decimal?)null;
        /// <summary>Bug 24: Tịnh bì thực tế = Net cân đầu ra − Net Weight (Σ OBD). Ưu tiên Σ multi-weight SKU.</summary>
        public decimal? ActualTare
        {
            get
            {
                decimal? weightOut = null;
                if (WeighOutLines != null && WeighOutLines.Count > 0)
                {
                    var sum = WeighOutLines.Sum(x => x.Weight);
                    if (sum > 0m) weightOut = sum;
                }
                if (!weightOut.HasValue && VehicleWeightOut.HasValue)
                    weightOut = VehicleWeightOut.Value;
                if (!weightOut.HasValue) return null;
                return weightOut.Value - ObdNetWeightTotal;
            }
        }
        /// <summary>#16: Ship-to Party = mã từ OBD đại diện (cột ShipToParty); không lấy Name / đăng ký KH.</summary>
        public string FirstObdShipTo
        {
            get
            {
                var first = ObdList?.FirstOrDefault(x => !string.IsNullOrWhiteSpace(x.ShipToParty));
                return first == null ? "" : (first.ShipToParty ?? "").Trim();
            }
        }
        /// <summary>Bug 45: Ship-to Party Name từ OBD đại diện (fallback mã).</summary>
        public string FirstObdShipToName
        {
            get
            {
                var firstName = ObdList?.FirstOrDefault(x => !string.IsNullOrWhiteSpace(x.ShipToPartyName));
                if (firstName != null) return (firstName.ShipToPartyName ?? "").Trim();
                return FirstObdShipTo;
            }
        }
        /// <summary>#19: STT từ B2 trở đi = LoadingOrder (TT đăng tài); fallback RecordNumber.</summary>
        public int DisplayStt =>
            (LoadingOrder.HasValue && LoadingOrder.Value > 0) ? LoadingOrder.Value : (RecordNumber ?? 0);
        /// <summary>#14: Check tải trọng = K (VehicleWeightMax) − Σ OBD NetWeight. Đỏ khi &gt; 10.</summary>
        public decimal CheckLoadWeight => VehicleWeightMax - ObdNetWeightTotal;
        /// <summary>
        /// #15: Chênh lệch cho phép theo Net Weight OBD:
        /// &gt; 20000 → 40; &gt; 10000 → 30; &gt; 0 → 20.
        /// </summary>
        public decimal? AllowedDiffKg
        {
            get
            {
                var net = ObdNetWeightTotal;
                if (net > 20000m) return 40m;
                if (net > 10000m) return 30m;
                if (net > 0m) return 20m;
                return null;
            }
        }
        /// <summary>Chênh lệch bì = Tịnh bì thực tế − Tịnh bì lý thuyết.</summary>
        public decimal? TareDiffKg =>
            ActualTare.HasValue && TheoreticalTare.HasValue
                ? ActualTare.Value - TheoreticalTare.Value
                : (decimal?)null;
        /// <summary>
        /// Duyệt cân xe:
        /// - Hàng xá (GoodsType=1): |NetWeightRepeat − NetWeightTruck| ≤ 30 → OK; ngược lại → PM REVIEWED.
        /// - Hàng bao: Chênh lệch bì ≤ -23 → Thiếu hàng; &gt; cho phép × 110% → PM REVIEWED; còn lại → OK.
        /// </summary>
        public string WeightApproveStatus
        {
            get
            {
                // Hàng xá: ưu tiên |Repete − Truck|. Thiếu (cột bulk đang ẩn) → fallback công thức hàng bao.
                if (GoodsType == 1 && NetWeightRepeat.HasValue && NetWeightTruck.HasValue)
                {
                    var bulkDiff = Math.Abs(NetWeightRepeat.Value - NetWeightTruck.Value);
                    return bulkDiff <= 30m ? "OK" : "PM REVIEWED";
                }
                var diff = TareDiffKg;
                if (!diff.HasValue) return null;
                if (diff.Value <= -23m) return "Thiếu hàng";
                var allowed = AllowedDiffKg;
                if (!allowed.HasValue) return null;
                if (diff.Value > allowed.Value * 1.10m) return "PM REVIEWED";
                if (diff.Value <= allowed.Value) return "OK";
                return "OK";
            }
        }
        public decimal WeighInSkuTotal => WeighInSkuList != null ? WeighInSkuList.Sum(x => x.Weight) : 0m;

    }
}
