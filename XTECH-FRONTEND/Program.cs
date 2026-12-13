//https://learn.microsoft.com/vi-vn/aspnet/core/tutorials/first-mvc-app/adding-controller?view=aspnetcore-6.0&tabs=visual-studio
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.Extensions.Caching.Memory;
using MongoDB.Driver;
using StackExchange.Redis;
using XTECH_FRONTEND.IRepositories;
using XTECH_FRONTEND.Repositories;
using XTECH_FRONTEND.Services;
using XTECH_FRONTEND.Services.Queue;
using XTECH_FRONTEND.Services.Registration;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
builder.Services.AddRazorPages();
builder.Services.AddAuthentication(CookieAuthenticationDefaults.AuthenticationScheme)
        .AddCookie(options =>
        {
            // Cấu hình các tùy chọn khác cho cookie, ví dụ:
            options.LoginPath = "/login";
        });

// Configure CORS
builder.Services.AddCors(options =>
{
    options.AddPolicy("AllowAll", policy =>
    {
        policy.AllowAnyOrigin()
              .AllowAnyMethod()
              .AllowAnyHeader();
    });
});
builder.Services.AddHttpClient();
builder.Services.AddSingleton<IGoogleSheetsService, GoogleSheetsService>();
builder.Services.AddSingleton<IGoogleFormsService, GoogleFormsService>();
builder.Services.AddSingleton<IValidationService, ValidationService>();
builder.Services.AddSingleton<IMemoryCache, MemoryCache>();
builder.Services.AddSingleton<IZaloService, ZaloOfficialAccountService>();
// 1 MongoClient toàn app — giữ connection pool ấm (giống Compass)
builder.Services.AddSingleton<IMongoClient>(sp =>
    MongoConnectionFactory.CreateClient(sp.GetRequiredService<IConfiguration>()));
builder.Services.AddSingleton<IMongoService, MongoService>();

// Đăng ký xe: cấp số bằng Redis, đẩy dữ liệu vào RabbitMQ (không gọi API ngoài nữa)
builder.Services.Configure<RegistrationOptions>(builder.Configuration.GetSection(RegistrationOptions.SectionName));
builder.Services.PostConfigure<RegistrationOptions>(options =>
{
    if (int.TryParse(builder.Configuration["Redis:Database:db_common"], out var db))
    {
        options.RedisDb = db;
    }
});
builder.Services.AddSingleton<IConnectionMultiplexer>(_ =>
{
    var redisOptions = ConfigurationOptions.Parse($"{builder.Configuration["Redis:Host"]}:{builder.Configuration["Redis:Port"]}");
    redisOptions.AbortOnConnectFail = false;
    redisOptions.ConnectRetry = 5;
    return ConnectionMultiplexer.Connect(redisOptions);
});
builder.Services.AddSingleton<IRegistrationScheduleService, RegistrationScheduleService>();
builder.Services.AddSingleton<RedisQueueNumberAllocator>();
builder.Services.AddSingleton<MongoQueueNumberStore>();
builder.Services.AddSingleton<IQueueNumberAllocator, ResilientQueueNumberAllocator>();
builder.Services.AddSingleton<IRegistrationQueuePublisher, RabbitMqRegistrationPublisher>();
builder.Services.AddSingleton<PendingRegistrationStore>();
builder.Services.AddHostedService<PendingRegistrationRepublisher>();
// Add SignalR với cấu hình KeepAlive
builder.Services.AddSignalR(options =>
{
    options.ClientTimeoutInterval = TimeSpan.FromSeconds(60); // client timeout sau 60s
    options.KeepAliveInterval = TimeSpan.FromSeconds(15);     // server ping client mỗi 15s
});
var app = builder.Build();

// Warm-up Mongo ngay khi start — mở sẵn TCP, tránh cold connect lần insert đầu
_ = Task.Run(async () =>
{
    try
    {
        var config = app.Services.GetRequiredService<IConfiguration>();
        var client = app.Services.GetRequiredService<IMongoClient>();
        var dbName = config["MongoServer:catalog_log"] ?? "CarLog";
        var db = client.GetDatabase(dbName);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await db.RunCommandAsync<MongoDB.Bson.BsonDocument>(
            new MongoDB.Bson.BsonDocument("ping", 1), cancellationToken: cts.Token);
        app.Logger.LogInformation("Mongo warm-up OK ({Db} @ {Host})", dbName, config["MongoServer:Host"]);
    }
    catch (Exception ex)
    {
        app.Logger.LogWarning(ex, "Mongo warm-up thất bại — insert sau có thể retry");
    }
});

// Configure the HTTP request pipeline.
if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/Error");
    // The default HSTS value is 30 days. You may want to change this for production scenarios, see https://aka.ms/aspnetcore-hsts.
    app.UseHsts();
}
app.MapControllerRoute(
    name: "home",
    pattern: "/",
    defaults: new { controller = "Home", action = "Index" });
app.MapControllerRoute(
    name: "home",
    pattern: "/ListData",
    defaults: new { controller = "Home", action = "ListData" });
// Add SignalR

// Map Hub
app.MapHub<RegistrationHub>("/registrationHub");

app.UseCors("AllowAll");
app.UseHttpsRedirection();
app.UseStaticFiles();

app.UseRouting();

app.UseAuthorization();
app.MapRazorPages();
app.UseAuthentication();
app.Run();