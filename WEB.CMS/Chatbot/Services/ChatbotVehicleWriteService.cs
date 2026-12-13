using Entities.ViewModels.Car;
using Microsoft.AspNetCore.SignalR;
using Repositories.IRepositories;
using Utilities.Contants;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Services;

namespace WEB.CMS.Chatbot.Services
{
    public class ChatbotWriteOutcome
    {
        public bool Success { get; init; }
        public string Code { get; init; } = "ERROR";
        public string Message { get; init; } = string.Empty;
        public int Id { get; init; }
        public bool AlreadyExists { get; init; }
        public ChatbotVehicleDetailDto? Vehicle { get; init; }
    }

    /// <summary>
    /// Ghi dữ liệu xe cho chatbot — tái sử dụng RegistrationImportService và cùng rule UpdateStatus
    /// như CarController (không sửa controller cũ). Broadcast SignalR để UI đồng bộ.
    /// </summary>
    public class ChatbotVehicleWriteService
    {
        private readonly IVehicleInspectionRepository _vehicles;
        private readonly IAllCodeRepository _allCode;
        private readonly RegistrationImportService _importService;
        private readonly IHubContext<CarHub> _hub;

        public ChatbotVehicleWriteService(
            IVehicleInspectionRepository vehicles,
            IAllCodeRepository allCode,
            RegistrationImportService importService,
            IHubContext<CarHub> hub)
        {
            _vehicles = vehicles;
            _allCode = allCode;
            _importService = importService;
            _hub = hub;
        }

        public async Task<ChatbotWriteOutcome> RegisterAsync(ChatbotRegisterVehicleRequest request)
        {
            var plate = request.PlateNumber.Trim().ToUpperInvariant();
            var record = new RegistrationRecord
            {
                PlateNumber = plate,
                PhoneNumber = request.PhoneNumber?.Trim() ?? string.Empty,
                Name = request.CustomerName?.Trim() ?? string.Empty,
                GPLX = request.DriverName?.Trim() ?? string.Empty,
                Referee = request.VehicleLoad?.Trim() ?? string.Empty,
                Camp = request.Camp?.Trim() ?? string.Empty,
                QueueNumber = request.QueueNumber,
                RegistrationTime = request.RegistrationTime ?? DateTime.Now,
                ZaloStatus = "Chatbot"
            };

            var result = await _importService.ImportIfNotExistsAsync(record);
            if (!result.Success)
            {
                return new ChatbotWriteOutcome
                {
                    Success = false,
                    Code = "SQL_INSERT_FAILED",
                    Message = "Ghi đăng ký xe thất bại"
                };
            }

            var detail = await _vehicles.GetDetailtVehicleInspection(result.Id);
            return new ChatbotWriteOutcome
            {
                Success = true,
                Code = result.AlreadyExists ? "DUPLICATE" : "INSERTED",
                Message = result.AlreadyExists
                    ? "Xe đã có trong hệ thống (idempotent)"
                    : "Đăng ký xe thành công",
                Id = result.Id,
                AlreadyExists = result.AlreadyExists,
                Vehicle = detail == null ? null : ChatbotVehicleMapper.ToDetail(detail)
            };
        }

        public async Task<ChatbotWriteOutcome> UpdateStatusAsync(int id, ChatbotUpdateStatusRequest request)
        {
            var detail = await _vehicles.GetDetailtVehicleInspection(id);
            if (detail == null)
            {
                return new ChatbotWriteOutcome
                {
                    Success = false,
                    Code = "NOT_FOUND",
                    Message = $"Không tìm thấy xe Id={id}"
                };
            }

            var model = ChatbotVehicleMapper.ToUpdateModel(detail);
            var status = request.Status;
            var type = request.Type;
            var weight = request.Weight;
            var note = request.Note;
            var updated = 0;

            switch (type)
            {
                case 1: // B1 bảo vệ — VehicleStatus
                    {
                        if (detail.LoadingStatus == (int)LoadingStatus.Da_HTTC)
                            return Fail("Xe đã hoàn thành thủ tục CS");
                        if (detail.VehicleStatus == status)
                            return Fail("Tình trạng xe không thay đổi");

                        model.VehicleStatus = status;
                        model.VehicleArrivalDate = DateTime.Now;
                        model.ProtectNotes = note ?? model.ProtectNotes;
                        detail.VehicleArrivalDate = model.VehicleArrivalDate;
                        detail.ProtectNotes = model.ProtectNotes;
                        updated = await _vehicles.UpdateCar(model);
                        if (updated > 0 && status == (int)VehicleStatus.Da_Den_NM)
                        {
                            var order = await _vehicles.AssignLoadingOrder(detail.Id);
                            if (order.HasValue)
                            {
                                detail.LoadingOrder = order;
                                model.LoadingOrder = order;
                            }
                        }
                        if (updated > 0)
                        {
                            await ApplyStatusNameAsync(detail, AllCodeType.VEHICLE_STATUS, model.VehicleStatus, (n, v) =>
                            {
                                detail.VehicleStatus = v;
                                detail.VehicleStatusName = n;
                            });
                            if (status == (int)VehicleStatus.Da_Den_NM)
                                await _hub.Clients.All.SendAsync("ListCartoFactory_Da_SL", detail);
                            else
                                await _hub.Clients.All.SendAsync(
                                    status == (int)VehicleStatus.Rac ? "ListCartoFactory_rac" : "ListCartoFactory",
                                    detail);
                        }
                        break;
                    }
                case 2: // B2 LoadType + Rank
                    {
                        model.Rank = status switch
                        {
                            1 => (int)RankType.Bac,
                            0 => (int)RankType.Vang,
                            2 => (int)RankType.Kim_Cuong,
                            _ => model.Rank
                        };
                        if (weight > 0)
                            await _vehicles.UpdateVehicleLoadTaken(id, weight);
                        model.LoadType = status;
                        updated = await _vehicles.UpdateCar(model);
                        if (updated > 0)
                        {
                            await ApplyStatusNameAsync(detail, AllCodeType.LOAD_TYPE, status, (n, v) =>
                            {
                                detail.LoadType = v;
                                detail.LoadTypeName = n;
                            });
                            detail.VehicleLoadTaken = weight;
                            detail.Rank = model.Rank;
                            var ranks = await _allCode.GetListSortByName(AllCodeType.Rank_Type);
                            detail.RankName = ranks?.FirstOrDefault(s => s.CodeValue == model.Rank)?.Description ?? "";
                            await _hub.Clients.All.SendAsync("ListProcessingIsLoading", detail);
                        }
                        break;
                    }
                case 8: // B2 hoàn tất thủ tục
                    {
                        if (detail.VehicleWeighingType == (int)VehicleWeighingType.DA_Vao_Can)
                            return Fail("Xe đã vào cân");
                        if (detail.LoadingStatus == status)
                            return Fail("Tình trạng xe không thay đổi");
                        if (weight > 0)
                            await _vehicles.UpdateVehicleLoadTaken(id, weight);
                        model.LoadingStatus = status;
                        model.ProcessingIsLoadingDate = DateTime.Now;
                        detail.ProcessingIsLoadingDate = model.ProcessingIsLoadingDate;
                        updated = await _vehicles.UpdateCar(model);
                        if (updated > 0)
                        {
                            await ApplyStatusNameAsync(detail, AllCodeType.LOADINGSTATUS, status, (n, v) =>
                            {
                                detail.LoadingStatus = v;
                                detail.LoadingStatusName = n;
                            });
                            detail.VehicleLoadTaken = weight;
                            if (status == (int)LoadingStatus.Da_HTTC)
                                await _hub.Clients.All.SendAsync("ListProcessingIsLoading_Da_SL", detail);
                            else
                                await _hub.Clients.All.SendAsync("ListProcessingIsLoading", detail);
                        }
                        break;
                    }
                case 3: // B3 gọi cân
                    {
                        if (detail.VehicleWeighedstatus == (int)VehicleWeighedstatus.Da_Can_Xong_Dau_Cao)
                            return Fail("Xe đã cân xong đầu vào");
                        if (detail.VehicleWeighingType == status)
                            return Fail("Tình trạng xe không thay đổi");
                        if (status == (int)VehicleWeighingType.DA_Vao_Can)
                        {
                            model.VehicleWeighingTimeComeIn = DateTime.Now;
                            detail.VehicleWeighingTimeComeIn = model.VehicleWeighingTimeComeIn;
                        }
                        model.VehicleWeighingType = status;
                        updated = await _vehicles.UpdateCar(model);
                        if (updated > 0)
                        {
                            await ApplyStatusNameAsync(detail, AllCodeType.VEHICLEWEIGHING_TYPE, status, (n, v) =>
                            {
                                detail.VehicleWeighingType = v;
                                detail.VehicleWeighingTypeName = n;
                            });
                            if (status == (int)VehicleWeighingType.DA_Vao_Can)
                                await _hub.Clients.All.SendAsync("ListCallTheScale_Da_SL", detail);
                            else if (detail.LoadType == (int)LoadType.Xanh || detail.LoadType == (int)LoadType.Do)
                                await _hub.Clients.All.SendAsync("ListCallTheScale_0", detail);
                            else
                                await _hub.Clients.All.SendAsync("ListCallTheScale_1", detail);
                        }
                        break;
                    }
                case 9: // B4 cân đầu vào
                    {
                        if (model.VehicleTroughStatus != null
                            && model.VehicleTroughStatus != (int)VehicleTroughStatus.Blank)
                            return Fail("Xe đang được gọi vào máng");
                        if (detail.VehicleWeighedstatus == status)
                            return Fail("Tình trạng xe không thay đổi");
                        model.VehicleWeighedstatus = status;
                        if (status == (int)VehicleWeighedstatus.Da_Can_Xong_Dau_Cao)
                        {
                            model.VehicleWeighingTimeComeOut = DateTime.Now;
                            model.VehicleTroughStatus = (int)VehicleTroughStatus.Blank;
                            detail.VehicleWeighingTimeComeOut = model.VehicleWeighingTimeComeOut;
                        }
                        updated = await _vehicles.UpdateCar(model);
                        if (updated > 0)
                        {
                            await ApplyStatusNameAsync(detail, AllCodeType.VEHICLEWEIGHEDSTATUS, status, (n, v) =>
                            {
                                detail.VehicleWeighedstatus = v;
                                detail.VehicleWeighedstatusName = n;
                            });
                            if (status == (int)VehicleWeighedstatus.Da_Can_Xong_Dau_Cao)
                                await _hub.Clients.All.SendAsync("ListWeighedInput_Da_SL", detail);
                            else
                                await _hub.Clients.All.SendAsync("ListWeighedInput", detail);
                        }
                        break;
                    }
                case 7: // B6 cân ra
                    {
                        model.VehicleWeighingStatus = status;
                        if (status == (int)VehicleWeighingStatus.DA_Can_Ra
                            || status == (int)VehicleWeighingStatus.Quay_Lai_KT)
                        {
                            model.VehicleWeighingTimeComplete = DateTime.Now;
                            detail.VehicleWeighingTimeComplete = model.VehicleWeighingTimeComplete;
                        }
                        updated = await _vehicles.UpdateCar(model);
                        if (updated > 0)
                        {
                            await ApplyStatusNameAsync(detail, AllCodeType.VEHICLEWEIGHINGSTATUS, status, (n, v) =>
                            {
                                detail.VehicleWeighingStatus = v;
                                detail.VehicleWeighingStatusName = n;
                            });
                            detail.ListTroughWeight = await _vehicles.GetListTroughWeightByVehicleInspectionId(detail.Id);
                            if (status == (int)VehicleWeighingStatus.DA_Can_Ra)
                                await _hub.Clients.All.SendAsync("ListVehicles_Da_SL", detail);
                            else
                                await _hub.Clients.All.SendAsync("ListVehicles", detail);
                        }
                        break;
                    }
                default:
                    return Fail("Type không được hỗ trợ", "INVALID_TYPE");
            }

            if (updated <= 0)
            {
                return new ChatbotWriteOutcome
                {
                    Success = false,
                    Code = "UPDATE_FAILED",
                    Message = "Cập nhật không thành công",
                    Id = id
                };
            }

            var refreshed = await _vehicles.GetDetailtVehicleInspection(id);
            return new ChatbotWriteOutcome
            {
                Success = true,
                Code = "UPDATED",
                Message = "Cập nhật thành công",
                Id = id,
                Vehicle = refreshed == null ? null : ChatbotVehicleMapper.ToDetail(refreshed)
            };
        }

        public async Task<ChatbotWriteOutcome> UpdateNotesAsync(int id, ChatbotUpdateNotesRequest request)
        {
            var detail = await _vehicles.GetDetailtVehicleInspection(id);
            if (detail == null)
            {
                return new ChatbotWriteOutcome
                {
                    Success = false,
                    Code = "NOT_FOUND",
                    Message = $"Không tìm thấy xe Id={id}"
                };
            }

            var model = ChatbotVehicleMapper.ToUpdateModel(detail);
            if (request.ProtectNotes != null) model.ProtectNotes = request.ProtectNotes;
            if (request.CSNotes != null) model.CSNotes = request.CSNotes;
            if (request.CSInternalNotes != null) model.CSInternalNotes = request.CSInternalNotes;
            if (request.Note != null) model.Note = request.Note;

            var updated = await _vehicles.UpdateCar(model);
            if (updated <= 0)
            {
                return new ChatbotWriteOutcome
                {
                    Success = false,
                    Code = "UPDATE_FAILED",
                    Message = "Cập nhật ghi chú thất bại",
                    Id = id
                };
            }

            if (request.CSNotes != null)
            {
                await _hub.Clients.All.SendAsync("CSNoteUpdated", new { id, csNotes = request.CSNotes });
            }
            if (request.CSInternalNotes != null)
            {
                await _hub.Clients.All.SendAsync("CSInternalNoteUpdated", new { id, csInternalNotes = request.CSInternalNotes });
            }

            var refreshed = await _vehicles.GetDetailtVehicleInspection(id);
            return new ChatbotWriteOutcome
            {
                Success = true,
                Code = "UPDATED",
                Message = "Cập nhật ghi chú thành công",
                Id = id,
                Vehicle = refreshed == null ? null : ChatbotVehicleMapper.ToDetail(refreshed)
            };
        }

        private static ChatbotWriteOutcome Fail(string message, string code = "BUSINESS_RULE") =>
            new() { Success = false, Code = code, Message = message };

        private async Task ApplyStatusNameAsync(
            CartoFactoryModel detail,
            string allCodeType,
            int? codeValue,
            Action<string, int?> apply)
        {
            var allcode = await _allCode.GetListSortByName(allCodeType);
            var item = allcode?.FirstOrDefault(s => s.CodeValue == codeValue);
            apply(item?.Description ?? "", codeValue);
        }
    }
}
