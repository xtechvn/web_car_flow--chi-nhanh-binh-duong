using System;
using System.Collections.Generic;
using System.Text;

namespace Entities.ConfigModels
{
    public class DataBaseConfig
    {
        public DBConfig SqlServer { get; set; }
        public IPConfig Redis { get; set; }
        public IPConfig Elastic { get; set; }
    }

    public class DBConfig
    {
        /// <summary>DB CMS này (Bình Dương) — LocationType = 4 và toàn bộ màn CMS.</summary>
        public string ConnectionString { get; set; }
        /// <summary>Hà Nam — LocationType = 0 hoặc 1.</summary>
        public string ConnectionString1 { get; set; }
        /// <summary>Long An — LocationType = 2.</summary>
        public string ConnectionString2 { get; set; }
        /// <summary>Bình Định — LocationType = 3 (Cargill_BinhDinh).</summary>
        public string ConnectionString3 { get; set; }
    }

    public class IPConfig
    {
        public string Host { get; set; }
    }

    public class DomainConfig
    {
        public string ImageStatic { get; set; }
    }
}
