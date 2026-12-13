using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Utilities.Contants
{
    public struct CacheName
    {
        // v2: bust stale permission cache so newly granted menus (e.g. OBD) appear without waiting for Redis KEYS delete
        public const string USER_ROLE = "CARGILL_Binh_Duong_USER_ROLE_v2_";
    }
}
