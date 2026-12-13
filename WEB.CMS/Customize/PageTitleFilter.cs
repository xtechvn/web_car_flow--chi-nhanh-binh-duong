using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Filters;
using Repositories.IRepositories;
using Utilities;

namespace WEB.CMS.Customize
{
    /// <summary>
    /// Đặt title tab Chrome theo tên menu khớp URL hiện tại.
    /// </summary>
    public class PageTitleFilter : IAsyncActionFilter
    {
        private readonly IMenuRepository _menuRepository;
        private readonly ManagementUser _managementUser;

        public PageTitleFilter(IMenuRepository menuRepository, ManagementUser managementUser)
        {
            _menuRepository = menuRepository;
            _managementUser = managementUser;
        }

        public async Task OnActionExecutionAsync(ActionExecutingContext context, ActionExecutionDelegate next)
        {
            await next();

            try
            {
                if (context.Controller is not Controller controller)
                    return;
                if (context.Result is not ViewResult)
                    return;

                var path = NormalizePath(context.HttpContext.Request.Path.Value);
                if (IsHomePath(path))
                {
                    if (string.IsNullOrWhiteSpace(controller.ViewData["Title"]?.ToString()))
                        controller.ViewData["Title"] = "Cargill";
                    return;
                }

                // #31: tab Chrome theo tên ngắn B1–B6 (không lấy tên menu dài)
                var shortTitle = ResolveShortTabTitle(path);
                if (!string.IsNullOrWhiteSpace(shortTitle))
                {
                    controller.ViewData["Title"] = shortTitle;
                    return;
                }

                var menuTitle = await ResolveMenuTitleAsync(path);
                if (!string.IsNullOrWhiteSpace(menuTitle))
                {
                    controller.ViewData["Title"] = menuTitle;
                    return;
                }

                if (string.IsNullOrWhiteSpace(controller.ViewData["Title"]?.ToString()))
                    controller.ViewData["Title"] = "Cargill";
            }
            catch
            {
                // không chặn response nếu resolve title lỗi
            }
        }

        private async Task<string?> ResolveMenuTitleAsync(string path)
        {
            IEnumerable<int> menuIds = Array.Empty<int>();
            var currentUser = _managementUser.GetCurrentUser();
            if (currentUser?.Permissions != null && currentUser.Permissions.Any())
            {
                menuIds = currentUser.Permissions
                    .Where(s => s.PermissionId == (int)PermissionType.TRUY_CAP)
                    .Select(s => s.MenuId)
                    .ToList();
            }

            var menus = await _menuRepository.GetMenuPermissionOfUser(menuIds);
            if (menus == null || !menus.Any())
                return null;

            var withLinks = menus
                .Where(m => !string.IsNullOrWhiteSpace(m.Link))
                .Select(m => new { Menu = m, Link = NormalizePath(m.Link) })
                .ToList();

            var exact = withLinks.FirstOrDefault(x => x.Link == path);
            if (exact != null)
                return PickTitle(exact.Menu.Title, exact.Menu.Name);

            // Khớp prefix dài nhất (vd. /SummaryReport/DailyStatistics → /SummaryReport)
            var prefix = withLinks
                .Where(x => x.Link != "/" && (path == x.Link || path.StartsWith(x.Link + "/", StringComparison.Ordinal)))
                .OrderByDescending(x => x.Link.Length)
                .FirstOrDefault();

            return prefix == null ? null : PickTitle(prefix.Menu.Title, prefix.Menu.Name);
        }

        private static string PickTitle(string? title, string? name)
        {
            if (!string.IsNullOrWhiteSpace(title)) return title.Trim();
            if (!string.IsNullOrWhiteSpace(name)) return name.Trim();
            return "Cargill";
        }

        private static string NormalizePath(string? path)
        {
            if (string.IsNullOrWhiteSpace(path)) return "/";
            path = path.Trim().TrimEnd('/').ToLowerInvariant();
            if (path.Length == 0) return "/";
            return path.StartsWith('/') ? path : "/" + path;
        }

        private static bool IsHomePath(string path)
        {
            return path == "/" || path == "/home" || path == "/home/index";
        }

        private static string? ResolveShortTabTitle(string path)
        {
            return path switch
            {
                "/car/cartofactory" => "B1 Xe đến",
                "/car/processingisloading" => "B2 Đăng tài",
                "/car/callthescale" => "B3 Gọi cân",
                "/car/weighedinput" => "B4 Cân vào",
                "/listcar/carcalllist" => "B5 Gọi máng",
                "/listcar/listvehicles" => "B6 Cân ra",
                "/summaryreport" => "Báo cáo",
                _ => path.StartsWith("/summaryreport/", StringComparison.Ordinal) ? "Báo cáo" : null
            };
        }
    }
}
