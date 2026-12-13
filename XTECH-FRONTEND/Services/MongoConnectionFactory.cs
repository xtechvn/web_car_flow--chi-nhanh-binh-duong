using MongoDB.Driver;

namespace XTECH_FRONTEND.Services
{
    /// <summary>
    /// Tạo MongoClient ổn định cho FE (dùng 1 instance singleton toàn app).
    /// </summary>
    public static class MongoConnectionFactory
    {
        public static MongoClient CreateClient(IConfiguration configuration)
        {
            return new MongoClient(CreateSettings(configuration));
        }

        public static MongoClientSettings CreateSettings(IConfiguration configuration)
        {
            var user = configuration["MongoServer:user"] ?? string.Empty;
            var pwdRaw = configuration["MongoServer:pwd"] ?? string.Empty;
            var pwd = Uri.UnescapeDataString(pwdRaw);
            var port = int.TryParse(configuration["MongoServer:Port"], out var p) ? p : 27017;
            var authSource = configuration["MongoServer:AuthSource"] ?? "admin";

            var preferLocal = string.Equals(
                configuration["MongoServer:PreferLocalhost"], "true", StringComparison.OrdinalIgnoreCase);
            var host = preferLocal
                ? (configuration["MongoServer:LocalHost"] ?? "127.0.0.1")
                : (configuration["MongoServer:Host"] ?? "127.0.0.1");

            return new MongoClientSettings
            {
                Server = new MongoServerAddress(host, port),
                Credential = MongoCredential.CreateCredential(authSource, user, pwd),
                DirectConnection = true,
                ServerSelectionTimeout = TimeSpan.FromSeconds(30),
                ConnectTimeout = TimeSpan.FromSeconds(30),
                SocketTimeout = TimeSpan.FromSeconds(60),
                // Giữ ít nhất 1 connection sống — giống Compass, tránh cold TCP mỗi insert
                MaxConnectionPoolSize = 50,
                MinConnectionPoolSize = 1,
                WaitQueueTimeout = TimeSpan.FromSeconds(30),
                HeartbeatInterval = TimeSpan.FromSeconds(10),
                RetryWrites = true
            };
        }
    }
}
