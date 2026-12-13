using MongoDB.Bson;
using MongoDB.Driver;
using XTECH_FRONTEND.IRepositories;
using XTECH_FRONTEND.Model;
using XTECH_FRONTEND.Utilities;

namespace XTECH_FRONTEND.Services
{
    public class MongoService : IMongoService
    {
        private readonly IConfiguration _configuration;
        private readonly IMongoClient _client;
        private readonly ILogger<MongoService> _logger;

        public MongoService(
            IConfiguration configuration,
            IMongoClient client,
            ILogger<MongoService> logger)
        {
            _configuration = configuration;
            _client = client;
            _logger = logger;
        }

        public async Task<long> Insert(RegistrationRecord model)
        {
            try
            {
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
                IMongoDatabase db = _client.GetDatabase(_configuration["MongoServer:catalog_log"]);
                var log = new RegistrationRecord
                {
                    _id = ObjectId.GenerateNewId().ToString(),
                    PhoneNumber = model.PhoneNumber,
                    PlateNumber = model.PlateNumber.ToUpper(),
                    Name = model.Name,
                    Referee = model.Referee.ToUpper(),
                    GPLX = model.GPLX.ToUpper(),
                    QueueNumber = model.QueueNumber,
                    RegistrationTime = model.RegistrationTime,
                    ZaloStatus = model.ZaloStatus,
                    Camp = model.Camp
                };
                var collection = db.GetCollection<RegistrationRecord>(_configuration["MongoServer:Data_Car"]);
                await collection.InsertOneAsync(log, cancellationToken: cts.Token);
                return model.QueueNumber;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Mongo Insert lỗi biển {Plate}", model.PlateNumber);
                throw;
            }
        }

        /// <summary>Ghi Mongo kèm retry nền — dùng chung 1 MongoClient (pool giữ ấm).</summary>
        public async Task<long> InsertWithRetryAsync(RegistrationRecord model, int maxAttempts = 5)
        {
            Exception? last = null;
            for (var attempt = 1; attempt <= maxAttempts; attempt++)
            {
                try
                {
                    var result = await Insert(model);
                    if (result > 0) return result;
                }
                catch (Exception ex)
                {
                    last = ex;
                    _logger.LogWarning("Mongo Insert attempt {Attempt}/{Max}: {Msg}",
                        attempt, maxAttempts, Short(ex.Message));
                }

                if (attempt < maxAttempts)
                    await Task.Delay(TimeSpan.FromSeconds(2 + attempt * 2));
            }

            _ = Task.Run(() => LogHelper.InsertLogTelegram(
                $"Mongo Insert lỗi: {model.PlateNumber} số {model.QueueNumber} — " +
                $"{last?.GetType().Name ?? "Error"}: {Short(last?.Message)} (sau {maxAttempts} lần)"));
            return 0;
        }

        public async Task<int> CheckPlateNumber(string PlateNumber)
        {
            try
            {
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
                IMongoDatabase db = _client.GetDatabase(_configuration["MongoServer:catalog_log"]);
                var todayStart = DateTime.Today;
                var cutoffTime = todayStart.AddHours(18);
                var collection = db.GetCollection<RegistrationRecord>(_configuration["MongoServer:Data_Car"]);
                var filter = Builders<RegistrationRecord>.Filter.Empty;
                filter &= Builders<RegistrationRecord>.Filter.Eq(n => n.PlateNumber, PlateNumber);
                filter &= Builders<RegistrationRecord>.Filter.Gte("RegistrationTime", cutoffTime.AddDays(-1));
                filter &= Builders<RegistrationRecord>.Filter.Lte("RegistrationTime", cutoffTime);
                var list_data = await collection.Find(filter).ToListAsync(cts.Token);
                return list_data != null && list_data.Count > 0 ? 1 : 0;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "CheckPlateNumber Mongo lỗi");
            }
            return 0;
        }

        public List<RegistrationRecordMongo> GetList()
        {
            var list = new List<RegistrationRecordMongo>();
            try
            {
                var now = DateTime.Now;
                var expireAt = new DateTime(now.Year, now.Month, now.Day, 17, 55, 0);
                IMongoDatabase db = _client.GetDatabase(_configuration["MongoServer:catalog_log"]);
                var collection = db.GetCollection<RegistrationRecordMongo>(_configuration["MongoServer:Data_Car"]);
                var filter = Builders<RegistrationRecordMongo>.Filter.Empty;
                if (now >= expireAt)
                    filter &= Builders<RegistrationRecordMongo>.Filter.Gte("RegistrationTime", expireAt);
                else
                    filter &= Builders<RegistrationRecordMongo>.Filter.Gte("RegistrationTime", expireAt.AddDays(-1));

                list = collection.Find(filter)
                    .Sort(Builders<RegistrationRecordMongo>.Sort.Ascending("QueueNumber"))
                    .Limit(500)
                    .ToList();
                return list;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "GetList Mongo lỗi");
                _ = Task.Run(() => LogHelper.InsertLogTelegram("GetList - MongoService: " + Short(ex.Message)));
            }
            return list;
        }

        private static string Short(string? msg)
        {
            if (string.IsNullOrEmpty(msg)) return "(không có message)";
            return msg.Length <= 200 ? msg : msg.Substring(0, 200) + "...";
        }
    }
}
