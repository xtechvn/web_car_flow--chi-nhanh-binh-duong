using Entities.Models;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Entities.ViewModels
{
    public class InspectionModel: Inspection
    {
        public string TrangThai { get; set; }
        public bool IsNew { get; set; }
    }
}
