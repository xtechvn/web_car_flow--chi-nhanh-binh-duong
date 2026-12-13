using DAL;
using Entities.ConfigModels;
using Entities.Models;
using Entities.ViewModels;
using Microsoft.EntityFrameworkCore.Metadata.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Newtonsoft.Json;
using Repositories.IRepositories;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Threading.Tasks;
using Utilities;
using Utilities.Contants;

namespace Repositories.Repositories
{
    public class AllCodeRepository : IAllCodeRepository
    {
        private readonly ILogger<AllCodeRepository> _logger;
        private readonly AllCodeDAL _AllCodeDAL;


        public AllCodeRepository(IOptions<DataBaseConfig> dataBaseConfig, ILogger<AllCodeRepository> logger)
        {
            _logger = logger;
            _AllCodeDAL = new AllCodeDAL(dataBaseConfig.Value.SqlServer.ConnectionString);
    
        }

        public async Task<long> Create(AllCode model)
        {
            try
            {
                var entity = new AllCode()
                {
                    CodeValue = model.CodeValue,
                    CreateDate = DateTime.Now,
                    Description = model.Description,
                    OrderNo = model.CodeValue,
                    Type = model.Type
                };
                var rs = await _AllCodeDAL.CreateAsync(entity);
                if (entity.Id > 0)
                {
                    var allCode = _AllCodeDAL.GetById(entity.Id);
                    if (allCode != null && allCode.Result != null)
                    {
                        var allCodeEntity = allCode.Result;
                        allCodeEntity.CodeValue = (short)allCodeEntity.Id;
                        allCodeEntity.OrderNo = (short)allCodeEntity.Id;
                        await _AllCodeDAL.UpdateAsync(allCodeEntity);
                    }
                }
                return entity.Id;
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("Create - AllCodeRepository" + ex);
                return -1;
            }
        }

        public Task<long> Delete(int id)
        {
            throw new NotImplementedException();
        }

        public List<AllCode> GetAll()
        {
            return _AllCodeDAL.GetAll();
        }

        public async Task<AllCode> GetById(int Id)
        {
            return await _AllCodeDAL.GetById(Id);
        }

        public AllCode GetByType(string type)
        {
            return _AllCodeDAL.GetByType(type);
        }

        public List<AllCode> GetListAllAsync()
        {
            return GetListAllAsync().ToList();
        }

        public List<AllCode> GetListByType(string type)
        {
            return _AllCodeDAL.GetListByType(type);
        }

        public async Task<long> Update(AllCode model)
        {
            try
            {
                var entity = await _AllCodeDAL.GetById(model.Id);
                entity.CodeValue = model.CodeValue;
                entity.Description = model.Description;
                entity.OrderNo = model.CodeValue;
                entity.Type = model.Type;
                entity.UpdateTime = DateTime.Now;
                await _AllCodeDAL.UpdateAsync(entity);
                return model.Id;
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("Update - AllCodeRepository" + ex);
                return -1;
            }
        }
        public async Task<short> GetLastestCodeValueByType(string type)
        {
            return await _AllCodeDAL.GetLastestCodeValueByType(type);
        }
        public async Task<short> GetLastestOrderNoByType(string type)
        {
            return await _AllCodeDAL.GetLastestOrderNoByType(type);
        }
        public async Task<AllCode> GetIDIfValueExists(string type, string description)
        {
            return await _AllCodeDAL.GetIfDescriptionExists(type, description);
        }
        public async Task<List<AllCode>> GetListSortByName(string type_name)
        {
            return await _AllCodeDAL.GetListSortByName(type_name);
        }

        public async Task<T> GetAllCodeValueByType<T>(string apiPrefix, string keyToken, string key, string type)
        {
            HttpClient httpClient = new HttpClient();
            var j_param = new Dictionary<string, string> {
                    { key,type }
                };
            var token = CommonHelper.Encode(JsonConvert.SerializeObject(j_param), keyToken);
            var content = new FormUrlEncodedContent(new[] { new KeyValuePair<string, string>("token", token) });
            var response = await httpClient.PostAsync(apiPrefix, content);
            var contents = await response.Content.ReadAsStringAsync();
            return JsonConvert.DeserializeObject<T>(contents);
        }

        public async Task<T> Sendata<T>(string apiPrefix, string keyToken, Dictionary<string, string> keyValuePairs)
        {
            HttpClient httpClient = new HttpClient();

            var token = CommonHelper.Encode(JsonConvert.SerializeObject(keyValuePairs), keyToken);
            var content = new FormUrlEncodedContent(new[] { new KeyValuePair<string, string>("token", token) });
            var response = await httpClient.PostAsync(apiPrefix, content);
            var contents = await response.Content.ReadAsStringAsync();
            return JsonConvert.DeserializeObject<T>(contents);
        }

        public async Task<long> InsertAllcode(AllCode model)
        {
            try
            {
                return await _AllCodeDAL.InsertAllcode(model);
            }
            catch(Exception ex)
            {
                LogHelper.InsertLogTelegram("InsertAllcode - AllCodeRepository" + ex);
                return -1;
            }
            
        }  
        public async Task<long> UpdateAllCode(AllCode model)
        {
            try
            {
                return await _AllCodeDAL.UpdateAllCode(model);
            }
            catch(Exception ex)
            {
                LogHelper.InsertLogTelegram("InsertAllcode - AllCodeRepository" + ex);
                return -1;
            }
            
        }
        public async Task<long> UpdateResetTime(int Id,DateTime? time)
        {
            try
            {
                var entity = await _AllCodeDAL.GetById(Id);
              
                entity.UpdateTime = time;
                await _AllCodeDAL.UpdateAsync(entity);
                return Id;
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateResetTime - AllCodeRepository" + ex);
                return -1;
            }
        }

        public const decimal DefaultVehicleWeightMaxRatio = 1.1m;

        public async Task<decimal> GetVehicleWeightMaxRatio()
        {
            var row = await EnsureVehicleWeightMaxRatio();
            if (row != null
                && decimal.TryParse(row.Description, System.Globalization.NumberStyles.Any,
                    System.Globalization.CultureInfo.InvariantCulture, out var ratio)
                && ratio > 0)
            {
                return ratio;
            }
            return DefaultVehicleWeightMaxRatio;
        }

        public async Task<AllCode> EnsureVehicleWeightMaxRatio()
        {
            var list = await _AllCodeDAL.GetListSortByName(AllCodeType.VEHICLE_WEIGHT_MAX_RATIO);
            var row = list?.FirstOrDefault();
            if (row != null) return row;

            var entity = new AllCode
            {
                Type = AllCodeType.VEHICLE_WEIGHT_MAX_RATIO,
                CodeValue = 1,
                OrderNo = 1,
                Description = DefaultVehicleWeightMaxRatio.ToString(System.Globalization.CultureInfo.InvariantCulture),
                CreateDate = DateTime.Now,
                Status = 0
            };
            var newId = await _AllCodeDAL.CreateAsync(entity);
            if (newId > 0)
            {
                entity.Id = (int)newId;
                return entity;
            }
            return (await _AllCodeDAL.GetListSortByName(AllCodeType.VEHICLE_WEIGHT_MAX_RATIO))?.FirstOrDefault();
        }

        public async Task<long> UpdateVehicleWeightMaxRatio(int id, decimal ratio)
        {
            try
            {
                var entity = await _AllCodeDAL.GetById(id);
                if (entity == null) return -1;
                entity.Description = ratio.ToString(System.Globalization.CultureInfo.InvariantCulture);
                entity.UpdateTime = DateTime.Now;
                await _AllCodeDAL.UpdateAsync(entity);
                return id;
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateVehicleWeightMaxRatio - AllCodeRepository: " + ex);
                return -1;
            }
        }

        public async Task<string> GetDateDisplayFormat()
        {
            var row = await EnsureDateDisplayFormat();
            var pattern = CmsDateDisplay.Normalize(row?.Description);
            CmsDateDisplay.Set(pattern);
            return pattern;
        }

        public async Task<AllCode> EnsureDateDisplayFormat()
        {
            var list = await _AllCodeDAL.GetListSortByName(AllCodeType.DATE_DISPLAY_FORMAT);
            var row = list?.FirstOrDefault();
            if (row != null)
            {
                CmsDateDisplay.Set(row.Description);
                return row;
            }

            var entity = new AllCode
            {
                Type = AllCodeType.DATE_DISPLAY_FORMAT,
                CodeValue = 0,
                OrderNo = 1,
                Description = CmsDateDisplay.FullYear,
                CreateDate = DateTime.Now,
                Status = 0
            };
            var newId = await _AllCodeDAL.CreateAsync(entity);
            if (newId > 0)
            {
                entity.Id = (int)newId;
                CmsDateDisplay.Set(entity.Description);
                return entity;
            }
            return (await _AllCodeDAL.GetListSortByName(AllCodeType.DATE_DISPLAY_FORMAT))?.FirstOrDefault();
        }

        public async Task<long> UpdateDateDisplayFormat(int id, string format)
        {
            try
            {
                var pattern = CmsDateDisplay.Normalize(format);
                var entity = await _AllCodeDAL.GetById(id);
                if (entity == null) return -1;
                entity.Description = pattern;
                entity.CodeValue = (short)(CmsDateDisplay.IsShortYear(pattern) ? 1 : 0);
                entity.UpdateTime = DateTime.Now;
                await _AllCodeDAL.UpdateAsync(entity);
                CmsDateDisplay.Set(pattern);
                return id;
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("UpdateDateDisplayFormat - AllCodeRepository: " + ex);
                return -1;
            }
        }
    }
}
