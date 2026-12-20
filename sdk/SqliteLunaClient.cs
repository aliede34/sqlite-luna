using System;
using System.Globalization;
using System.Linq;
using System.Net.Http;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading.Tasks;

namespace SqliteLuna
{
    public class LunaClient : IDisposable
    {
        private static readonly Regex TableIdentRegex = new Regex("^[A-Za-z_][A-Za-z0-9_]{0,127}$", RegexOptions.Compiled);
        private readonly string _baseUrl;
        private readonly string? _apiKey;
        private readonly HttpClient _http = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };

        public LunaClient(string baseUrl = "http://127.0.0.1:7432", string? apiKey = null)
        {
            _baseUrl = baseUrl.TrimEnd('/');
            _apiKey = apiKey;
        }

        public void Dispose()
        {
            _http.Dispose();
        }

        private static string ValidateTable(string table)
        {
            if (string.IsNullOrEmpty(table) || !TableIdentRegex.IsMatch(table))
                throw new ArgumentException($"Invalid table identifier: {table}", nameof(table));
            return table;
        }

        private async Task<string> RequestAsync(HttpMethod method, string path, string? body = null)
        {
            using var req = new HttpRequestMessage(method, $"{_baseUrl}{path}");
            if (body != null)
            {
                req.Content = new StringContent(body, Encoding.UTF8, "text/plain");
            }
            if (!string.IsNullOrEmpty(_apiKey))
                req.Headers.Add("X-API-Key", _apiKey);

            using var resp = await _http.SendAsync(req);
            resp.EnsureSuccessStatusCode();
            return await resp.Content.ReadAsStringAsync();
        }

        public Task<string> QueryAsync(string sql)
        {
            return RequestAsync(HttpMethod.Post, "/api/query", sql);
        }

        public Task<string> TablesAsync()
        {
            return RequestAsync(HttpMethod.Get, "/api/tables");
        }

        public Task<string> StatsAsync()
        {
            return RequestAsync(HttpMethod.Get, "/api/stats");
        }

        public Task<string> VectorSearchAsync(string table, double[] vector, int topK = 5)
        {
            var safeTable = ValidateTable(table);
            var k = topK > 0 ? topK : 5;
            var vecStr = "[" + string.Join(", ", vector.Select(v =>
            {
                if (!double.IsFinite(v)) throw new ArgumentException($"Invalid vector element: {v}", nameof(vector));
                return v.ToString(CultureInfo.InvariantCulture);
            })) + "]";
            return QueryAsync($"VECTOR_SEARCH({safeTable}, '{vecStr}', {k})");
        }

        public Task<string> FulltextSearchAsync(string table, string query, int topK = 5)
        {
            var safeTable = ValidateTable(table);
            var k = topK > 0 ? topK : 5;
            var safeQuery = query.Replace("'", "''");
            return QueryAsync($"FULLTEXT_SEARCH({safeTable}, '{safeQuery}', {k})");
        }

        public Task<string> ExplainAsync(string sql)
        {
            return QueryAsync($"EXPLAIN {sql}");
        }

        public Task<string> BatchAsync(string sql)
        {
            return RequestAsync(HttpMethod.Post, "/api/batch", sql);
        }

        public Task<string> ClusterAsync()
        {
            return RequestAsync(HttpMethod.Get, "/api/cluster");
        }

        public Task<string> PerfAsync()
        {
            return RequestAsync(HttpMethod.Get, "/api/perf");
        }

        public Task<string> DatabasesAsync()
        {
            return RequestAsync(HttpMethod.Get, "/api/databases");
        }
    }
}
