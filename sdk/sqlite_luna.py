import json
import math
import re
import urllib.request

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")


class LunaClient:
    def __init__(self, base_url="http://127.0.0.1:7432", api_key=None):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key

    @staticmethod
    def _validate_table(table):
        if not isinstance(table, str) or not _IDENT_RE.match(table):
            raise ValueError(f"Invalid table identifier: {table!r}")
        return table

    def _request(self, path, method="GET", body=None):
        headers = {"Content-Type": "text/plain; charset=utf-8"}
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        data = body.encode("utf-8") if body is not None else None
        req = urllib.request.Request(f"{self.base_url}{path}", data=data, headers=headers, method=method)
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def query(self, sql):
        return self._request("/api/query", method="POST", body=sql)

    def tables(self):
        return self._request("/api/tables")

    def stats(self):
        return self._request("/api/stats")

    def vector_search(self, table, vector, top_k=5):
        safe_table = self._validate_table(table)
        k = max(1, int(top_k))
        nums = []
        for x in vector:
            f = float(x)
            if not math.isfinite(f):
                raise ValueError(f"Invalid vector element: {x!r}")
            nums.append(str(f))
        vec_str = "[" + ", ".join(nums) + "]"
        return self.query(f"VECTOR_SEARCH({safe_table}, '{vec_str}', {k})")

    def fulltext_search(self, table, query, top_k=5):
        safe_table = self._validate_table(table)
        k = max(1, int(top_k))
        safe_query = str(query).replace("'", "''")
        return self.query(f"FULLTEXT_SEARCH({safe_table}, '{safe_query}', {k})")

    def explain(self, sql):
        return self.query(f"EXPLAIN {sql}")

    def batch(self, sql):
        return self._request("/api/batch", method="POST", body=sql)

    def cluster(self):
        return self._request("/api/cluster")

    def perf(self):
        return self._request("/api/perf")

    def databases(self):
        return self._request("/api/databases")
