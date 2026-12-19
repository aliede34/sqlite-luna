export class LunaClient {
  constructor(baseUrl = "http://127.0.0.1:7432", apiKey = null) {
    this.baseUrl = baseUrl.replace(/\/$/, "");
    this.apiKey = apiKey;
  }

  async _request(path, method = "GET", body = null) {
    const headers = { "Content-Type": "text/plain; charset=utf-8" };
    if (this.apiKey) headers["X-API-Key"] = this.apiKey;
    const res = await fetch(`${this.baseUrl}${path}`, { method, headers, body });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return res.json();
  }

  query(sql) {
    return this._request("/api/query", "POST", sql);
  }

  tables() {
    return this._request("/api/tables");
  }

  stats() {
    return this._request("/api/stats");
  }

  vectorSearch(table, vector, topK = 5) {
    const vecStr = `[${vector.join(", ")}]`;
    return this.query(`VECTOR_SEARCH(${table}, '${vecStr}', ${topK})`);
  }

  fulltextSearch(table, query, topK = 5) {
    const safeQuery = String(query).replace(/'/g, "''");
    return this.query(`FULLTEXT_SEARCH(${table}, '${safeQuery}', ${topK})`);
  }

  explain(sql) {
    return this.query(`EXPLAIN ${sql}`);
  }

  batch(sql) {
    return this._request('POST', '/api/batch', sql);
  }

  cluster() {
    return this._request('GET', '/api/cluster');
  }

  perf() {
    return this._request('GET', '/api/perf');
  }

  databases() {
    return this._request('GET', '/api/databases');
  }
}
