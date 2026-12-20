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

  _validateTable(table) {
    const t = String(table ?? "");
    if (!/^[A-Za-z_][A-Za-z0-9_]{0,127}$/.test(t)) {
      throw new Error(`Invalid table identifier: ${t}`);
    }
    return t;
  }

  vectorSearch(table, vector, topK = 5) {
    const safeTable = this._validateTable(table);
    const k = Math.max(1, parseInt(topK, 10) || 5);
    const nums = vector.map((v) => {
      const n = Number(v);
      if (!Number.isFinite(n)) throw new Error(`Invalid vector element: ${v}`);
      return String(n);
    });
    const vecStr = `[${nums.join(", ")}]`;
    return this.query(`VECTOR_SEARCH(${safeTable}, '${vecStr}', ${k})`);
  }

  fulltextSearch(table, query, topK = 5) {
    const safeTable = this._validateTable(table);
    const k = Math.max(1, parseInt(topK, 10) || 5);
    const safeQuery = String(query).replace(/'/g, "''");
    return this.query(`FULLTEXT_SEARCH(${safeTable}, '${safeQuery}', ${k})`);
  }

  explain(sql) {
    return this.query(`EXPLAIN ${sql}`);
  }

  batch(sql) {
    return this._request("/api/batch", "POST", sql);
  }

  cluster() {
    return this._request("/api/cluster", "GET");
  }

  perf() {
    return this._request("/api/perf", "GET");
  }

  databases() {
    return this._request("/api/databases", "GET");
  }
}
