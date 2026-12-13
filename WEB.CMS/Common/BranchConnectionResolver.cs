using Microsoft.Extensions.Configuration;

namespace WEB.CMS.Common
{
    /// <summary>
    /// Chọn connection SQL theo location_type / LocationType (n8n TTS).
    /// 0 hoặc 1 = Hà Nam (Cargill),
    /// 2 = Long An (Cargill_LongAn),
    /// 3 = Bình Định (Cargill_BinhDinh),
    /// 4 hoặc mặc định = Bình Dương CMS này (Cargill_BinhDuong_v2 / ConnectionString).
    /// </summary>
    public static class BranchConnectionResolver
    {
        public static string GetConnectionString(IConfiguration configuration, int locationType)
        {
            var sql = configuration.GetSection("DataBaseConfig:SqlServer");
            string? conn = locationType switch
            {
                2 => FirstConnection(sql, "ConnectionString2", "ConnectionString_longan"),
                3 => FirstConnection(sql, "ConnectionString3", "ConnectionString_binhdinh"),
                4 => FirstConnection(sql, "ConnectionString"),
                0 or 1 => FirstConnection(sql, "ConnectionString1"),
                _ => FirstConnection(sql, "ConnectionString")
            };

            if (string.IsNullOrWhiteSpace(conn))
                throw new InvalidOperationException($"ConnectionString chưa cấu hình cho location_type={locationType}.");

            return conn;
        }

        private static string? FirstConnection(IConfigurationSection sql, params string[] keys)
        {
            foreach (var key in keys)
            {
                var value = sql[key];
                if (!string.IsNullOrWhiteSpace(value))
                    return value;
            }
            return null;
        }
    }
}
