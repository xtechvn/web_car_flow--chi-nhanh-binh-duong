using Entities.ViewModels.Car;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using RabbitMQ.Client;
using System.Net.Http.Headers;
using System.Text;
using Utilities;
using static Utilities.QueueHelper;

namespace WEB.CMS.Services
{
    public class WorkQueueClient
    {
        private readonly QueueSettingViewModel queue_setting;
        private readonly ConnectionFactory factory;
        private readonly IConfiguration _configuration;
        private static readonly HttpClient _http = new HttpClient { Timeout = TimeSpan.FromSeconds(15) };

        public WorkQueueClient(IConfiguration configuration)
        {
            _configuration = configuration;
            queue_setting = new QueueSettingViewModel()
            {
                host = _configuration["Queue:Host"],
                port = Convert.ToInt32(_configuration["Queue:Port"]),
                v_host = _configuration["Queue:V_Host"],
                username = _configuration["Queue:Username"],
                password = _configuration["Queue:Password"],
            };
            factory = new ConnectionFactory()
            {
                HostName = queue_setting.host,
                UserName = queue_setting.username,
                Password = queue_setting.password,
                VirtualHost = queue_setting.v_host,
                // AMQP thật = 5672. Config Port thường là 15672 (management UI) — không dùng cho AMQP.
                Port = Protocols.DefaultProtocol.DefaultPort,
                RequestedConnectionTimeout = TimeSpan.FromSeconds(5),
                HandshakeContinuationTimeout = TimeSpan.FromSeconds(5),
                ContinuationTimeout = TimeSpan.FromSeconds(5)
            };
        }

        public bool SyncQueue(RegistrationRecord model)
        {
            try
            {
                if (string.IsNullOrWhiteSpace(model.link_receiver_audio))
                {
                    model.link_receiver_audio = BuildLinkReceiverAudio();
                }

                // n8n đọc location_type → form upload-audio (Bình Dương = 4)
                if (model.location_type <= 0)
                {
                    model.location_type = ResolveLocationType();
                }

                var queueName = _configuration["Queue:QueueSyncES"];
                if (string.IsNullOrWhiteSpace(queueName))
                    throw new InvalidOperationException("Thiếu config Queue:QueueSyncES");

                var _data_push = JsonConvert.SerializeObject(model);
                Console.WriteLine($"[SyncQueue] publish start queue={queueName} plate={model.PlateNumber} booking={model.Bookingid}");

                if (!this.InsertQueueSimpleDurable(_data_push, queueName))
                {
                    Console.WriteLine($"[SyncQueue] FAIL queue={queueName} plate={model.PlateNumber}");
                    _ = Task.Run(() => LogHelper.InsertLogTelegram(
                        $"SyncQueue FAIL queue={queueName} plate={model.PlateNumber} booking={model.Bookingid}"));
                    return false;
                }

                Console.WriteLine($"[SyncQueue] OK queue={queueName} plate={model.PlateNumber} booking={model.Bookingid}");
                _ = Task.Run(() => LogHelper.InsertLogTelegram(
                    $"SyncQueue OK queue={queueName} plate={model.PlateNumber} booking={model.Bookingid} hasVoice={!string.IsNullOrWhiteSpace(model.text_voice)} hasMore={(model.audio_more != null && model.audio_more.Count > 0)}"));
                return true;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[SyncQueue] EX {ex.GetType().Name}: {ex.Message}");
                _ = Task.Run(() => LogHelper.InsertLogTelegram("SyncQueue - WorkQueueClient: " + ex.GetType().Name + ": " + ex.Message));
            }
            return false;
        }

        private int ResolveLocationType()
        {
            if (int.TryParse(_configuration["RegistrationConsumer:LocationType"], out var fromConfig) && fromConfig > 0)
                return fromConfig;
            return 4; // CMS Bình Dương
        }

        /// <summary>
        /// PublicBaseUrl + LinkReceiverAudio path (vd. https://be... + /api/vehicleaudio/upload-audio).
        /// Nếu LinkReceiverAudio đã là URL tuyệt đối thì dùng nguyên.
        /// </summary>
        private string BuildLinkReceiverAudio()
        {
            var pathOrUrl = (_configuration["RegistrationConsumer:LinkReceiverAudio"]
                ?? _configuration["AudioUpload:ReceiverUrl"]
                ?? "/api/vehicleaudio/upload-audio").Trim();

            if (Uri.TryCreate(pathOrUrl, UriKind.Absolute, out _))
                return pathOrUrl;

            var baseUrl = (_configuration["RegistrationConsumer:PublicBaseUrl"]
                ?? _configuration["AudioUpload:PublicBaseUrl"]
                ?? string.Empty).Trim().TrimEnd('/');

            if (string.IsNullOrEmpty(baseUrl))
                return pathOrUrl;

            if (!pathOrUrl.StartsWith('/'))
                pathOrUrl = "/" + pathOrUrl;

            return baseUrl + pathOrUrl;
        }

        public bool InsertQueueSimple(string message, string queueName)
        {
            return InsertQueueSimpleDurable(message, queueName);
        }

        /// <summary>
        /// Ưu tiên HTTP Management :15672 (nhanh, ổn từ máy local).
        /// AMQP :5672 chỉ fallback — hay timeout 5–8s trên laptop → làm treo Push/Import.
        /// </summary>
        public bool InsertQueueSimpleDurable(string message, string queueName)
        {
            if (TryPublishManagementHttp(message, queueName, out var httpErr))
                return true;

            Console.WriteLine($"[SyncQueue] HTTP mgmt fail → AMQP fallback. httpErr={httpErr}");
            if (TryPublishAmqp(message, queueName, out var amqpErr))
                return true;

            Console.WriteLine($"[SyncQueue] BOTH FAIL http={httpErr}; amqp={amqpErr}");
            _ = Task.Run(() => LogHelper.InsertLogTelegram(
                $"InsertQueue FAIL http={httpErr}; amqp={amqpErr}; queue={queueName}"));
            return false;
        }

        private bool TryPublishAmqp(string message, string queueName, out string error)
        {
            error = null;
            try
            {
                using (var connection = factory.CreateConnection())
                using (var channel = connection.CreateModel())
                {
                    channel.QueueDeclare(queue: queueName,
                                     durable: true,
                                     exclusive: false,
                                     autoDelete: false,
                                     arguments: null);

                    var props = channel.CreateBasicProperties();
                    props.Persistent = true;
                    props.ContentType = "application/json";

                    var body = Encoding.UTF8.GetBytes(message);
                    channel.BasicPublish(exchange: "",
                                         routingKey: queueName,
                                         basicProperties: props,
                                         body: body);
                    Console.WriteLine($"[SyncQueue] AMQP OK queue={queueName}");
                    return true;
                }
            }
            catch (Exception ex)
            {
                error = ex.GetType().Name + ": " + ex.Message;
                return false;
            }
        }

        private bool TryPublishManagementHttp(string message, string queueName, out string error)
        {
            error = null;
            try
            {
                var mgmtPort = queue_setting.port > 0 ? queue_setting.port : 15672;
                // Port config nếu nhầm 5672 thì ép sang 15672 cho management
                if (mgmtPort == 5672) mgmtPort = 15672;

                var vhostEnc = Uri.EscapeDataString(queue_setting.v_host ?? "/");
                var url = $"http://{queue_setting.host}:{mgmtPort}/api/exchanges/{vhostEnc}/amq.default/publish";

                var bodyObj = new JObject
                {
                    ["properties"] = new JObject
                    {
                        ["delivery_mode"] = 2,
                        ["content_type"] = "application/json"
                    },
                    ["routing_key"] = queueName,
                    ["payload_encoding"] = "string",
                    ["payload"] = message
                };

                using var req = new HttpRequestMessage(HttpMethod.Post, url);
                var token = Convert.ToBase64String(
                    Encoding.ASCII.GetBytes($"{queue_setting.username}:{queue_setting.password}"));
                req.Headers.Authorization = new AuthenticationHeaderValue("Basic", token);
                req.Content = new StringContent(bodyObj.ToString(Formatting.None), Encoding.UTF8, "application/json");

                using var resp = _http.Send(req);
                var respText = resp.Content.ReadAsStringAsync().GetAwaiter().GetResult();
                if (!resp.IsSuccessStatusCode)
                {
                    error = $"HTTP {(int)resp.StatusCode}: {respText}";
                    return false;
                }

                var routed = false;
                try
                {
                    var jo = JObject.Parse(respText);
                    routed = jo.Value<bool?>("routed") == true;
                }
                catch { /* ignore */ }

                if (!routed)
                {
                    error = "routed=false: " + respText;
                    return false;
                }

                Console.WriteLine($"[SyncQueue] HTTP mgmt OK queue={queueName} url={url}");
                return true;
            }
            catch (Exception ex)
            {
                error = ex.GetType().Name + ": " + ex.Message;
                return false;
            }
        }
    }
}
