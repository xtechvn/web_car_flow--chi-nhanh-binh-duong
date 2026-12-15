using Entities.ConfigModels;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.OpenApi.Models;
using Repositories.IRepositories;
using Repositories.Repositories;
using WEB.CMS.Chatbot.Cache;
using WEB.CMS.Chatbot.Data;
using WEB.CMS.Chatbot.Middleware;
using WEB.CMS.Chatbot.Models;
using WEB.CMS.Chatbot.Services;
using WEB.CMS.Chatbot.Swagger;
using WEB.CMS.Customize;
using WEB.CMS.Services;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
builder.Services.AddScoped<PageTitleFilter>();
builder.Services.AddControllersWithViews(options =>
{
    options.Filters.AddService<PageTitleFilter>();
});
builder.Services.AddSession();
builder.Services.Configure<FormOptions>(options =>
{
    options.MultipartBodyLengthLimit = 1024 * 1024 * 100; // Limit upload size to 100MB
});
builder.Services.AddAuthentication(CookieAuthenticationDefaults.AuthenticationScheme).AddCookie(options =>
{
    options.AccessDeniedPath = new PathString("/Account/RedirectLogin");
    options.LoginPath = new PathString("/Account/RedirectLogin");
    options.ReturnUrlParameter = "url";
    options.ExpireTimeSpan = TimeSpan.FromMinutes(60); // nếu dùng ExpireTimeSpan thì  SlidingExpiration phải set là false. Như vậy cho dù tương tác hay k tương tác thì đều timeout theo thời gian đã set
    options.SlidingExpiration = true; //được sử dụng để thiết lập thời gian sống của cookie dựa trên thời gian cuối cùng mà người dùng đã tương tác với ứng dụng . Nếu người dùng tiếp tục tương tác với ứng dụng trước khi cookie hết hạn, thời gian sống của cookie sẽ được gia hạn thêm.

    options.Cookie = new CookieBuilder
    {
        HttpOnly = true,
        Name = "Net.Security.Cookie",
        Path = "/",
        SameSite = SameSiteMode.Lax,
        SecurePolicy = CookieSecurePolicy.SameAsRequest
    };

});
ConfigurationManager configuration = builder.Configuration; // allows both to access and to set up the config

builder.Services.Configure<DataBaseConfig>(configuration.GetSection("DataBaseConfig"));
builder.Services.Configure<DomainConfig>(configuration.GetSection("DomainConfig"));
builder.Services.Configure<ChatbotApiOptions>(configuration.GetSection(ChatbotApiOptions.SectionName));
builder.Services.Configure<ChatbotSsoOptions>(configuration.GetSection(ChatbotSsoOptions.SectionName));

// Register services
builder.Services.AddSingleton<IHttpContextAccessor, HttpContextAccessor>();
builder.Services.AddSingleton<IUserRepository, UserRepository>();
builder.Services.AddSingleton<IAllCodeRepository, AllCodeRepository>();
builder.Services.AddSingleton<IVehicleInspectionRepository, VehicleInspectionRepository>();
builder.Services.AddSingleton<IRoleRepository, RoleRepository>();
builder.Services.AddSingleton<IDepartmentRepository, DepartmentRepository>();
builder.Services.AddSingleton<IMenuRepository, MenuRepository>();
builder.Services.AddSingleton<IInspectionRepository, InspectionRepository>();
builder.Services.AddSingleton<IObdConfigRepository, ObdConfigRepository>();
builder.Services.AddSingleton<RedisConn>();
builder.Services.AddSingleton<RegistrationImportService>();
builder.Services.AddSingleton<RegistrationRecoveryService>();
builder.Services.AddSingleton<PlateAudioGuardService>();
builder.Services.AddHostedService<RedisSubscriberService>();
builder.Services.AddSingleton<ManagementUser>();

// Chatbot API (LangGraph / MCP) — read-only Q&A by default (WritesEnabled=false)
builder.Services.AddSingleton<IChatbotCache, ChatbotRedisCache>();
builder.Services.AddSingleton<ChatbotCacheHelper>();
builder.Services.AddSingleton<IChatbotReadRepository, ChatbotReadRepository>();
builder.Services.AddSingleton<ChatbotAudioReachabilityService>();
builder.Services.AddSingleton<ChatbotVehicleAudioService>();
builder.Services.AddSingleton<ChatbotVehicleQueryService>();
builder.Services.AddSingleton<ChatbotVehicleWriteService>();
builder.Services.AddSingleton<ChatbotDriverQueryService>();
builder.Services.AddSingleton<ChatbotOpsQueryService>();
builder.Services.AddSingleton<ChatbotAuditLogger>();

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(c =>
{
    c.SwaggerDoc("chatbot", new OpenApiInfo
    {
        Title = "Cargill CMS Chatbot API",
        Version = "v1",
        Description = "HTTP API for LangGraph chatbot / MCP tools — vehicle flow (Bình Dương). Write endpoints hidden unless ChatbotApi:WritesEnabled=true."
    });
    c.AddSecurityDefinition("ApiKey", new OpenApiSecurityScheme
    {
        Description = "API key trong header (mặc định X-Api-Key). Scopes: driver | read | write.",
        Name = "X-Api-Key",
        In = ParameterLocation.Header,
        Type = SecuritySchemeType.ApiKey,
        Scheme = "ApiKeyScheme"
    });
    c.AddSecurityRequirement(new OpenApiSecurityRequirement
    {
        {
            new OpenApiSecurityScheme
            {
                Reference = new OpenApiReference { Type = ReferenceType.SecurityScheme, Id = "ApiKey" }
            },
            Array.Empty<string>()
        }
    });
    // Chỉ document controller chatbot — tránh nhiễu MVC views
    c.DocInclusionPredicate((_, api) =>
        api.RelativePath != null &&
        api.RelativePath.StartsWith("api/chatbot", StringComparison.OrdinalIgnoreCase));
    c.DocumentFilter<ChatbotWritesDocumentFilter>();
});

// Add SignalR với cấu hình KeepAlive
builder.Services.AddSignalR(options =>
{
    options.ClientTimeoutInterval = TimeSpan.FromSeconds(60); // client timeout sau 60s
    options.KeepAliveInterval = TimeSpan.FromSeconds(15);     // server ping client mỗi 15s
});
var app = builder.Build();
if (!app.Environment.IsDevelopment())
{
    app.UseDeveloperExceptionPage();
}
else
{
    //app.UseExceptionHandler("/Error/Index");
    app.UseHsts();
}

app.UseSession();

app.UseHttpsRedirection();
app.UseDefaultFiles();
app.UseStaticFiles();
// app.UseAntiXssMiddleware();
app.UseRouting();
app.UseMiddleware<ChatbotLatencyMiddleware>();
app.UseAuthentication();
app.UseAuthorization();

var enableSwagger = configuration.GetValue("ChatbotApi:EnableSwagger", true);
if (enableSwagger)
{
    app.UseSwagger();
    app.UseSwaggerUI(c =>
    {
        c.SwaggerEndpoint("/swagger/chatbot/swagger.json", "Chatbot API v1");
        c.RoutePrefix = "swagger/chatbot";
    });
}

app.MapControllers();
app.MapControllerRoute(
    name: "default",
    pattern: "{controller=Home}/{action=Index}/{id?}");

// Map Hub
app.UseWebSockets();
app.MapHub<CarHub>("/CarHub");

app.Run();
