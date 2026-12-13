using DAL.Generic;
using DAL.StoreProcedure;
using Entities.Models;
using Entities.ViewModels.Car;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Utilities.Contants;
using Utilities;
using Microsoft.Data.SqlClient;
using Entities.ViewModels;
using Microsoft.EntityFrameworkCore;

namespace DAL
{
    public class InspectionDAL : GenericService<Inspection>
    {
        private static DbWorker _DbWorker;
        public InspectionDAL(string connection) : base(connection)
        {
            _DbWorker = new DbWorker(connection);
        }
        public async Task<List<InspectionModel>> GetListInspection(InspectionSearchModel searchModel)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@VehicleNumber", searchModel.VehicleNumber==null? DBNull.Value :searchModel.VehicleNumber),
                    new SqlParameter("@Type", searchModel.Type),

                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_GetListInspection, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    return dt.ToList<InspectionModel>();
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetListCartoFactory - VehicleInspectionDAL: " + ex);
            }
            return null;
        }
        public async Task<InspectionModel> GetDetailInspectionById(int id)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                {
                    new SqlParameter("@Id", id),
                   
                };
                var dt = _DbWorker.GetDataTable(StoreProcedureConstant.SP_GetDetailInspectionById, objParam);
                if (dt != null && dt.Rows.Count > 0)
                {
                    var data= dt.ToList<InspectionModel>();
                    return data[0];
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetListCartoFactory - VehicleInspectionDAL: " + ex);
            }
            return null;
        }
        public async Task<int> InsertInspection(Inspection model)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                 {
                        new SqlParameter("@VehicleNumber", model.VehicleNumber),
                        new SqlParameter("@ExpirationDate", model.ExpirationDate),
                        new SqlParameter("@VehicleWeight", model.VehicleWeight),
                        new SqlParameter("@InspectionDate", model.InspectionDate),
                        new SqlParameter("@VehicleWeightMax", model.VehicleWeightMax),
                        new SqlParameter("@ChassisNumber", (object?)model.ChassisNumber ?? DBNull.Value),
                        new SqlParameter("@TrailerNumber", (object?)model.TrailerNumber ?? DBNull.Value),
                        new SqlParameter("@TrailerWeight", (object?)model.TrailerWeight ?? 0m),
                        new SqlParameter("@KlccWeight", (object?)model.KlccWeight ?? DBNull.Value),
                        new SqlParameter("@TrailerChassisNumber", (object?)model.TrailerChassisNumber ?? DBNull.Value),
                        new SqlParameter("@TrailerExpirationDate", (object?)model.TrailerExpirationDate ?? DBNull.Value),
                 };
                var dt = _DbWorker.ExecuteNonQuery(StoreProcedureConstant.SP_InsertInspection, objParam);
                return dt;
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("InsertInspection - VehicleInspectionDAL: " + ex);
            }
            return -1;
        }
        public async Task<int> UpdateInspection(Inspection model)
        {
            try
            {
                SqlParameter[] objParam = new SqlParameter[]
                {

                    new SqlParameter("@Id", model.Id),
                    new SqlParameter("@VehicleNumber", model.VehicleNumber),
                    new SqlParameter("@ExpirationDate", model.ExpirationDate),
                    new SqlParameter("@VehicleWeight", model.VehicleWeight),
                    new SqlParameter("@InspectionDate", model.InspectionDate),
                    new SqlParameter("@VehicleWeightMax", model.VehicleWeightMax),
                    new SqlParameter("@ChassisNumber", (object?)model.ChassisNumber ?? DBNull.Value),
                    new SqlParameter("@TrailerNumber", (object?)model.TrailerNumber ?? DBNull.Value),
                    new SqlParameter("@TrailerWeight", (object?)model.TrailerWeight ?? 0m),
                    new SqlParameter("@KlccWeight", (object?)model.KlccWeight ?? DBNull.Value),
                    new SqlParameter("@TrailerChassisNumber", (object?)model.TrailerChassisNumber ?? DBNull.Value),
                    new SqlParameter("@TrailerExpirationDate", (object?)model.TrailerExpirationDate ?? DBNull.Value),
                };
                var dt = _DbWorker.ExecuteNonQuery(StoreProcedureConstant.SP_UpdateInspection, objParam);
                return dt;
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateInspection - VehicleInspectionDAL: " + ex);
            }
            return -1;
        }   
        public async Task<Inspection> CheckVehicleNumber(string VehicleNumber)
        {
            try
            {
                var plate = NormalizePlate(VehicleNumber);
                if (string.IsNullOrEmpty(plate)) return null;
                using (var _DbContext = new EntityDataContext(_connection))
                {
                    // Ưu tiên bản ghi hạn mới nhất (tránh JOIN/FirstOrDefault dính đăng kiểm cũ → báo Hết hạn sai)
                    var exact = await _DbContext.Inspections.AsNoTracking()
                        .Where(s => s.VehicleNumber == VehicleNumber || s.VehicleNumber == plate)
                        .OrderByDescending(s => s.ExpirationDate)
                        .ThenByDescending(s => s.Id)
                        .FirstOrDefaultAsync();
                    if (exact != null) return exact;

                    var list = await _DbContext.Inspections.AsNoTracking().ToListAsync();
                    return list
                        .Where(s => NormalizePlate(s.VehicleNumber) == plate)
                        .OrderByDescending(s => s.ExpirationDate)
                        .ThenByDescending(s => s.Id)
                        .FirstOrDefault();
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("CheckVehicleNumber - VehicleInspectionDAL: " + ex);
            }
            return null;
        }

        /// <summary>
        /// Map biển số đã normalize → ExpirationDate mới nhất (để gắn TT đăng kiểm trên B1 / RegisteredVehicle).
        /// </summary>
        public async Task<Dictionary<string, DateTime?>> GetLatestExpirationByPlatesAsync(IEnumerable<string> plates)
        {
            var result = new Dictionary<string, DateTime?>(StringComparer.OrdinalIgnoreCase);
            try
            {
                var wanted = plates?
                    .Select(NormalizePlate)
                    .Where(p => !string.IsNullOrEmpty(p))
                    .Distinct(StringComparer.OrdinalIgnoreCase)
                    .ToList() ?? new List<string>();
                if (wanted.Count == 0) return result;

                using (var _DbContext = new EntityDataContext(_connection))
                {
                    var all = await _DbContext.Inspections.AsNoTracking()
                        .Select(x => new { x.VehicleNumber, x.ExpirationDate, x.Id })
                        .ToListAsync();
                    foreach (var g in all.GroupBy(x => NormalizePlate(x.VehicleNumber), StringComparer.OrdinalIgnoreCase))
                    {
                        if (string.IsNullOrEmpty(g.Key) || !wanted.Contains(g.Key, StringComparer.OrdinalIgnoreCase))
                            continue;
                        var best = g.OrderByDescending(x => x.ExpirationDate).ThenByDescending(x => x.Id).FirstOrDefault();
                        result[g.Key] = best?.ExpirationDate;
                    }
                }
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetLatestExpirationByPlatesAsync - InspectionDAL: " + ex);
            }
            return result;
        }

        private static string NormalizePlate(string value)
        {
            if (string.IsNullOrWhiteSpace(value)) return "";
            var chars = value.ToUpperInvariant().Where(ch => char.IsLetterOrDigit(ch) || ch == '/').ToArray();
            return new string(chars);
        }
    }
}
