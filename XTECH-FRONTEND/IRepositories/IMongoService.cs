using XTECH_FRONTEND.Model;

namespace XTECH_FRONTEND.IRepositories
{
    public interface IMongoService
    {
        Task<long> Insert(RegistrationRecord model);
        Task<long> InsertWithRetryAsync(RegistrationRecord model, int maxAttempts = 3);
        Task<int> CheckPlateNumber(string PlateNumber);
        List<RegistrationRecordMongo> GetList();
    }
}
