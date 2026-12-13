using Microsoft.AspNetCore.Mvc;

namespace WEB.CMS.ViewComponents
{
    /// <summary>
    /// Thanh điều hướng cố định B2 ↔ B4 ↔ B6 (chỉ dùng trên 3 màn này).
    /// </summary>
    public class FlowJumpStepsViewComponent : ViewComponent
    {
        public IViewComponentResult Invoke()
        {
            var path = (HttpContext.Request.Path.Value ?? "").Trim().TrimEnd('/');
            ViewData["CurrentPath"] = path;
            return View();
        }
    }
}
