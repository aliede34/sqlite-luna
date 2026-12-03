using System;
using System.Net.Http;
using System.Text;
using System.Threading.Tasks;

namespace SqliteLuna
{
    public class LunaClient
    {
        private readonly string _baseUrl;
        private readonly string? _apiKey;
        private readonly HttpClient _http = new HttpClient();

        public LunaClient(string baseUrl = "http://127.0.0.1:7432", string? apiKey = null)
        {
            _baseUrl = baseUrl.TrimEnd('/');
            _apiKey = apiKey;
        }

        public async Task<string> QueryAsync(string sql)
        {
            using var req = new HttpRequestMessage(HttpMethod.Post, $"{_baseUrl}/api/query")
            {
                Content = new StringContent(sql, Encoding.UTF8, "text/plain")
            };
            if (!string.IsNullOrEmpty(_apiKey))
                req.Headers.Add("X-API-Key", _apiKey);

            using var resp = await _http.SendAsync(req);
            resp.EnsureSuccessStatusCode();
            return await resp.Content.ReadAsStringAsync();
        }
    }
}
