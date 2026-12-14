using System.Collections.Concurrent;
using System.Net.Http.Headers;
using Microsoft.Extensions.Options;
using WEB.CMS.Chatbot.Cache;
using WEB.CMS.Chatbot.Models;

namespace WEB.CMS.Chatbot.Services
{
    /// <summary>
    /// Optional HEAD (fallback ranged GET) probe for audio URLs.
    /// Results cached ~60s; max ~10 URLs; ~1.5s timeout each; parallel.
    /// </summary>
    public sealed class ChatbotAudioReachabilityService
    {
        public const int MaxUrls = 10;
        public static readonly TimeSpan ProbeTimeout = TimeSpan.FromMilliseconds(1500);
        public static readonly TimeSpan CacheTtl = TimeSpan.FromSeconds(60);

        private readonly IChatbotCache _cache;
        private readonly HttpClient _http;

        public ChatbotAudioReachabilityService(
            IChatbotCache cache,
            IOptions<ChatbotApiOptions>? options = null,
            HttpMessageHandler? handler = null)
        {
            _cache = cache;
            _http = handler != null
                ? new HttpClient(handler) { Timeout = ProbeTimeout }
                : new HttpClient { Timeout = ProbeTimeout };
        }

        public async Task<IReadOnlyDictionary<string, bool?>> CheckAsync(
            IEnumerable<string?> urls,
            CancellationToken ct = default)
        {
            var list = urls
                .Where(u => !string.IsNullOrWhiteSpace(u))
                .Select(u => u!.Trim())
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .Take(MaxUrls)
                .ToList();

            if (list.Count == 0)
                return new Dictionary<string, bool?>(StringComparer.OrdinalIgnoreCase);

            var result = new ConcurrentDictionary<string, bool?>(StringComparer.OrdinalIgnoreCase);

            await Task.WhenAll(list.Select(async url =>
            {
                result[url] = await CheckOneCachedAsync(url, ct);
            }));

            return result;
        }

        private async Task<bool?> CheckOneCachedAsync(string url, CancellationToken ct)
        {
            var hash = ChatbotCacheKeys.HashParams(url);
            var (cached, outcome, _) = await _cache.TryGetAsync<bool?>("audio/reachable", hash, ct);
            if (outcome == ChatbotCacheOutcome.Hit && cached.HasValue)
                return cached;

            bool? reachable;
            try
            {
                reachable = await ProbeAsync(url, ct);
            }
            catch
            {
                reachable = false;
            }

            if (reachable.HasValue)
                await _cache.SetAsync("audio/reachable", hash, reachable, CacheTtl, ct);

            return reachable;
        }

        private async Task<bool?> ProbeAsync(string url, CancellationToken ct)
        {
            if (!Uri.TryCreate(url, UriKind.Absolute, out var uri)
                || (uri.Scheme != Uri.UriSchemeHttp && uri.Scheme != Uri.UriSchemeHttps))
                return null;

            using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            cts.CancelAfter(ProbeTimeout);

            try
            {
                using var head = new HttpRequestMessage(HttpMethod.Head, uri);
                using var headResp = await _http.SendAsync(
                    head, HttpCompletionOption.ResponseHeadersRead, cts.Token);
                if ((int)headResp.StatusCode < 400)
                    return true;
                // Some hosts reject HEAD — fall through to ranged GET on 404/405/501
                if (headResp.StatusCode is not (
                    System.Net.HttpStatusCode.NotFound
                    or System.Net.HttpStatusCode.MethodNotAllowed
                    or System.Net.HttpStatusCode.NotImplemented))
                    return false;
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                return false;
            }
            catch (HttpRequestException)
            {
                // try GET below
            }

            try
            {
                using var get = new HttpRequestMessage(HttpMethod.Get, uri);
                get.Headers.Range = new RangeHeaderValue(0, 0);
                using var getResp = await _http.SendAsync(
                    get, HttpCompletionOption.ResponseHeadersRead, cts.Token);
                return (int)getResp.StatusCode < 400;
            }
            catch
            {
                return false;
            }
        }
    }
}
