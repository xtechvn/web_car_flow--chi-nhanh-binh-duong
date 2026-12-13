using Entities.Models;
using Microsoft.AspNetCore.Mvc;
using Repositories.IRepositories;
using Utilities;
using WEB.CMS.Customize;

namespace WEB.CMS.ViewComponents
{
    public class FlowStepsViewComponent : ViewComponent
    {
        private readonly IMenuRepository _menuRepository;
        private readonly ManagementUser _managementUser;

        public FlowStepsViewComponent(IMenuRepository menuRepository, ManagementUser managementUser)
        {
            _menuRepository = menuRepository;
            _managementUser = managementUser;
        }

        public async Task<IViewComponentResult> InvokeAsync()
        {
            var path = (HttpContext.Request.Path.Value ?? "").Trim().TrimEnd('/');
            var steps = await GetSteps(path);
            ViewData["CurrentStep"] = steps.FirstOrDefault(s =>
                string.Equals((s.Link ?? "").Trim().TrimEnd('/'), path, StringComparison.OrdinalIgnoreCase));
            return View(steps);
        }

        private async Task<List<Menu>> GetSteps(string path)
        {
            var blueprint = new (string Link, string Name)[]
            {
                ("/Car/RegisteredVehicle", "Danh sách xe đăng ký"),
                ("/Car/ProcessingIsLoading", "Xử lý đăng tải"),
                ("/Car/CallTheScale", "Bảo vệ 1 – Gọi xe vào cân"),
                ("/Car/WeighedInput", "Cân đầu vào & phân loại"),
                ("/ListCar/CarCallList", "Gọi xe vào máng & Xuất hàng"),
                ("/ListCar/ListVehicles", "Bảo vệ 2 – Cân ra & Hoàn tất"),
            };
            IEnumerable<int> menuIds = Enumerable.Empty<int>();
            var currentUser = _managementUser.GetCurrentUser();
            if (currentUser?.Permissions != null)
            {
                menuIds = currentUser.Permissions
                    .Where(s => s.PermissionId == (int)PermissionType.TRUY_CAP)
                    .Select(s => s.MenuId);
            }
            var menus = await _menuRepository.GetMenuPermissionOfUser(menuIds);
            var steps = new List<Menu>();
            for (var i = 0; i < blueprint.Length; i++)
            {
                var link = blueprint[i].Link;
                var menu = menus.FirstOrDefault(m => string.Equals((m.Link ?? "").Trim().TrimEnd('/'), link, StringComparison.OrdinalIgnoreCase));
                var isCurrent = string.Equals(link, path, StringComparison.OrdinalIgnoreCase);
                if (menu == null && !isCurrent)
                    continue;
                steps.Add(new Menu
                {
                    Link = string.IsNullOrWhiteSpace(menu?.Link) ? link : menu.Link.Trim(),
                    Name = blueprint[i].Name,
                    OrderNo = i + 1
                });
            }
            return steps;
        }
    }
}
