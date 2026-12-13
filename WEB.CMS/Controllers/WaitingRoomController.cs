using Entities.ViewModels.Car;
using Microsoft.AspNetCore.Mvc;
using Repositories.IRepositories;
using System.Collections.Generic;
using System.Linq;
using Utilities;
using Utilities.Contants;

namespace WEB.CMS.Controllers
{
    public class WaitingRoomController : Controller
    {
        private readonly IVehicleInspectionRepository _vehicleInspectionRepository;
        private readonly IAllCodeRepository _allCodeRepository;
        public WaitingRoomController(IVehicleInspectionRepository vehicleInspectionRepository, IAllCodeRepository allCodeRepository)
        {
            _vehicleInspectionRepository = vehicleInspectionRepository;
            _allCodeRepository = allCodeRepository;

        }
        public IActionResult Index()
        {
            return View();
        }
        public IActionResult CarCall()
        {
            return View();
        }
        public async Task<IActionResult> GetList(CartoFactorySearchModel SearchModel)
        {
            try
            {
                ViewBag.type = SearchModel.type;
                var AllCode = await _allCodeRepository.GetListSortByName(AllCodeType.LOADINGSTATUS);
                ViewBag.AllCode = AllCode;
                var AllCode2 = await _allCodeRepository.GetListSortByName(AllCodeType.LOAD_TYPE);
                ViewBag.AllCode2 = AllCode2;
                var AllCode3 = await _allCodeRepository.GetListSortByName(AllCodeType.Loading_Type);
                ViewBag.AllCode3 = AllCode3;
                var AllCode4 = await _allCodeRepository.GetListSortByName(AllCodeType.Rank_Type);
                ViewBag.AllCode4 = AllCode4;
                var data = await _vehicleInspectionRepository.GetListVehicleProcessingIsLoading(SearchModel);
                return PartialView(data);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetList - WaitingRoomController: " + ex);
            }
            return PartialView();
        }

        /// <summary>
        /// Section "Xử lý tài của CS":
        /// - Hiện xe đang ở B3 CallTheScale (chưa Đã vào cân) + xe B4 WeighedInput (chưa Đã cân vào).
        /// - Chọn Đã vào cân ở B3: xe chuyển sang nhóm B4 nhưng vẫn còn trên board (không loại).
        /// - Chỉ biến mất khi B4 chọn Đã cân vào (xuống Đã xử lý).
        /// </summary>
        public async Task<IActionResult> GetScaleList(CartoFactorySearchModel SearchModel)
        {
            try
            {
                ViewBag.type = 0;

                // B3 chưa xử lý: VehicleWeighingType null → SP lấy Blank / chưa Đã vào cân
                var b3Search = new CartoFactorySearchModel
                {
                    VehicleNumber = SearchModel.VehicleNumber,
                    PhoneNumber = SearchModel.PhoneNumber,
                    VehicleStatus = "0",
                    LoadType = null,
                    VehicleWeighingType = null,
                    VehicleTroughStatus = null,
                    TroughType = null,
                    VehicleWeighingStatus = null,
                    LoadingStatus = 0,
                    VehicleWeighedstatus = null,
                    type = 0
                };
                var b3 = await _vehicleInspectionRepository.GetListVehicleCallTheScale(b3Search)
                         ?? new List<CartoFactoryModel>();

                // B4 chưa xử lý: đã Đã vào cân, chưa Đã cân vào
                var b4Search = new CartoFactorySearchModel
                {
                    VehicleNumber = SearchModel.VehicleNumber,
                    PhoneNumber = SearchModel.PhoneNumber,
                    VehicleStatus = "0",
                    LoadType = null,
                    VehicleWeighingType = "0",
                    VehicleTroughStatus = null,
                    TroughType = null,
                    VehicleWeighingStatus = null,
                    LoadingStatus = 0,
                    VehicleWeighedstatus = null,
                    type = 0
                };
                var b4 = await _vehicleInspectionRepository.GetListVehicleWeighedInput(b4Search)
                         ?? new List<CartoFactoryModel>();

                var data = b3.Concat(b4)
                    .GroupBy(x => x.Id)
                    .Select(g => g.First())
                    .OrderBy(x => x.ProcessingIsLoadingDate ?? x.VehicleWeighingTimeComeIn ?? DateTime.MaxValue)
                    .ToList();

                return PartialView(data);
            }
            catch (Exception ex)
            {
                LogHelper.InsertLogTelegram("GetScaleList - WaitingRoomController: " + ex);
            }
            return PartialView();
        }
    }
}
