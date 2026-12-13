using Microsoft.AspNetCore.Mvc;
using Repositories.IRepositories;
using Utilities;

namespace WEB.CMS.ViewComponents
{
    public class CmsDateFormatViewComponent : ViewComponent
    {
        private readonly IAllCodeRepository _allCodeRepository;

        public CmsDateFormatViewComponent(IAllCodeRepository allCodeRepository)
        {
            _allCodeRepository = allCodeRepository;
        }

        public async Task<IViewComponentResult> InvokeAsync()
        {
            var format = await _allCodeRepository.GetDateDisplayFormat();
            ViewBag.DateFormat = format ?? CmsDateDisplay.FullYear;
            return View();
        }
    }
}
