use luna_core::{LunaEngine, QueryResult};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::thread;
use std::time::Instant;

static WAF_BLOCKED: AtomicU64 = AtomicU64::new(0);
static REPLICATION_ERRORS: AtomicU64 = AtomicU64::new(0);
static HTTP_REQUESTS_TOTAL: AtomicU64 = AtomicU64::new(0);
static START_TIME: OnceLock<Instant> = OnceLock::new();

fn uptime_seconds() -> u64 {
    START_TIME.get_or_init(Instant::now).elapsed().as_secs()
}

type Job = Box<dyn FnOnce() + Send + 'static>;

struct ThreadPool {
    workers: Vec<thread::JoinHandle<()>>,
    sender: Option<mpsc::Sender<Job>>,
}

impl ThreadPool {
    fn new(size: usize) -> Self {
        let size = size.max(1);
        let (sender, receiver) = mpsc::channel::<Job>();
        let receiver = Arc::new(Mutex::new(receiver));
        let mut workers = Vec::with_capacity(size);

        for _ in 0..size {
            let rx = Arc::clone(&receiver);
            let handle = thread::spawn(move || loop {
                let job = {
                    let lock = match rx.lock() {
                        Ok(g) => g,
                        Err(_) => break,
                    };
                    lock.recv()
                };
                match job {
                    Ok(job) => job(),
                    Err(_) => break,
                }
            });
            workers.push(handle);
        }

        Self {
            workers,
            sender: Some(sender),
        }
    }

    fn execute<F>(&self, f: F)
    where
        F: FnOnce() + Send + 'static,
    {
        if let Some(sender) = &self.sender {
            let _ = sender.send(Box::new(f));
        }
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        drop(self.sender.take());
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

fn parse_replica_peers(raw: &str) -> Vec<String> {
    raw.split(',')
        .filter_map(|part| {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                return None;
            }
            let without_scheme = trimmed
                .strip_prefix("http://")
                .or_else(|| trimmed.strip_prefix("https://"))
                .unwrap_or(trimmed);
            let host_port = without_scheme.split('/').next().unwrap_or("").trim();
            if host_port.is_empty() {
                None
            } else {
                Some(host_port.to_string())
            }
        })
        .collect()
}

fn is_mutating_sql(sql: &str) -> bool {
    sql.split(';').any(|stmt| {
        let upper = stmt.trim_start().to_ascii_uppercase();
        upper.starts_with("INSERT")
            || upper.starts_with("UPDATE")
            || upper.starts_with("DELETE")
            || upper.starts_with("CREATE")
            || upper.starts_with("DROP")
            || upper.starts_with("ALTER")
            || upper.starts_with("TRUNCATE")
            || upper.starts_with("REPLACE")
            || upper.starts_with("RESTORE")
    })
}

fn replicate_to_peers(peers: &[String], sql: &str) {
    if peers.is_empty() || !is_mutating_sql(sql) {
        return;
    }
    let peers = peers.to_vec();
    let sql = sql.to_string();
    let api_key = std::env::var("LUNA_API_KEY").ok().filter(|k| !k.is_empty());

    thread::spawn(move || {
        for peer in &peers {
            let ok = (|| -> std::io::Result<bool> {
                let mut stream = TcpStream::connect(peer)?;
                let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(3)));
                let _ = stream.set_write_timeout(Some(std::time::Duration::from_secs(3)));
                let auth_hdr = match &api_key {
                    Some(k) => format!("X-API-Key: {}\r\n", k),
                    None => String::new(),
                };
                let req = format!(
                    "POST /api/replicate HTTP/1.1\r\nHost: {}\r\nContent-Type: text/plain\r\n{}Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                    peer,
                    auth_hdr,
                    sql.len(),
                    sql
                );
                stream.write_all(req.as_bytes())?;
                stream.flush()?;
                let mut reader = BufReader::new(stream);
                let mut status_line = String::new();
                reader.read_line(&mut status_line)?;
                Ok(status_line.contains(" 200 "))
            })();
            if !matches!(ok, Ok(true)) {
                REPLICATION_ERRORS.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
}

fn format_metrics(engine: &LunaEngine) -> String {
    let s = engine.stats();
    let waf = WAF_BLOCKED.load(Ordering::Relaxed);
    let rep_err = REPLICATION_ERRORS.load(Ordering::Relaxed);
    let http_reqs = HTTP_REQUESTS_TOTAL.load(Ordering::Relaxed);
    let uptime = uptime_seconds();
    format!(
        "# HELP luna_oltp_queries_total Total OLTP queries executed\n\
         # TYPE luna_oltp_queries_total counter\n\
         luna_oltp_queries_total {}\n\
         # HELP luna_olap_queries_total Total OLAP queries executed\n\
         # TYPE luna_olap_queries_total counter\n\
         luna_olap_queries_total {}\n\
         # HELP luna_wal_writes_total Total WAL writes\n\
         # TYPE luna_wal_writes_total counter\n\
         luna_wal_writes_total {}\n\
         # HELP luna_waf_blocked_total Total requests blocked by WAF\n\
         # TYPE luna_waf_blocked_total counter\n\
         luna_waf_blocked_total {}\n\
         # HELP luna_tables_count Current number of tables\n\
         # TYPE luna_tables_count gauge\n\
         luna_tables_count {}\n\
         # HELP luna_rows_total Current total number of rows\n\
         # TYPE luna_rows_total gauge\n\
         luna_rows_total {}\n\
         # HELP luna_replication_errors_total Total replication errors\n\
         # TYPE luna_replication_errors_total counter\n\
         luna_replication_errors_total {}\n\
         # HELP luna_http_requests_total Total HTTP requests handled\n\
         # TYPE luna_http_requests_total counter\n\
         luna_http_requests_total {}\n\
         # HELP luna_uptime_seconds Server uptime in seconds\n\
         # TYPE luna_uptime_seconds gauge\n\
         luna_uptime_seconds {}\n",
        s.oltp_queries,
        s.olap_queries,
        s.wal_writes,
        waf,
        s.table_count,
        s.total_rows,
        rep_err,
        http_reqs,
        uptime
    )
}

fn waf_check(
    ip: &str,
    path: &str,
    req: &str,
    rate_map: &Mutex<HashMap<String, (u32, Instant)>>,
) -> Option<(&'static str, &'static str)> {
    // 1. Path traversal & XSS guard on URL path (including basic %2e/%3c decoding)
    let lower_path = path
        .to_ascii_lowercase()
        .replace("%2e", ".")
        .replace("%3c", "<")
        .replace("%2f", "/");
    if lower_path.contains("..")
        || lower_path.contains("<script")
        || lower_path.contains("etc/passwd")
        || lower_path.contains("cmd.exe")
    {
        WAF_BLOCKED.fetch_add(1, Ordering::Relaxed);
        return Some((
            "403 Forbidden",
            "{\"ok\":false,\"error\":\"WAF: Blocked malicious path\"}",
        ));
    }

    // 2. Payload size guard (max 1 MB)
    if req.len() > 1_048_576 {
        WAF_BLOCKED.fetch_add(1, Ordering::Relaxed);
        return Some((
            "413 Payload Too Large",
            "{\"ok\":false,\"error\":\"WAF: Payload too large\"}",
        ));
    }

    // 3. Per-IP Rate Limiter (max 120 req / 10 sec) with bounded map pruning
    if let Ok(mut map) = rate_map.lock() {
        let now = Instant::now();
        if map.len() > 1000 {
            map.retain(|_, v| now.duration_since(v.1).as_secs() < 10);
        }
        let entry = map.entry(ip.to_string()).or_insert((0, now));
        if now.duration_since(entry.1).as_secs() >= 10 {
            *entry = (1, now);
        } else {
            entry.0 += 1;
            if entry.0 > 120 {
                WAF_BLOCKED.fetch_add(1, Ordering::Relaxed);
                return Some((
                    "429 Too Many Requests",
                    "{\"ok\":false,\"error\":\"WAF: Rate limit exceeded\"}",
                ));
            }
        }
    }
    None
}

const WEB_HTML: &str = r#"<!DOCTYPE html>
<html lang="tr">
<head>
  <meta charset="utf-8">
  <title>sqlite-luna Studio</title>
  <style>
    :root { --bg: #090d16; --panel: #111827; --border: #1f2937; --accent: #38bdf8; --accent2: #818cf8; --text: #f3f4f6; --muted: #9ca3af; --ok: #34d399; --err: #f87171; }
    * { box-sizing: border-box; }
    body { font-family: 'Inter', system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); margin: 0; height: 100vh; display: flex; overflow: hidden; }
    .sidebar { width: 260px; background: var(--panel); border-right: 1px solid var(--border); display: flex; flex-direction: column; padding: 16px; }
    .brand { display: flex; align-items: center; gap: 10px; padding-bottom: 16px; border-bottom: 1px solid var(--border); }
    .brand-title { font-size: 18px; font-weight: 700; color: var(--accent); letter-spacing: -0.3px; }
    .badge { font-size: 10px; background: rgba(56,189,248,0.15); color: var(--accent); padding: 2px 7px; border-radius: 99px; font-weight: 600; }
    .sec-title { font-size: 11px; text-transform: uppercase; letter-spacing: 0.8px; color: var(--muted); margin: 18px 0 8px; font-weight: 600; }
    .table-list { flex: 1; overflow-y: auto; display: flex; flex-direction: column; gap: 4px; }
    .tbl-item { display: flex; justify-content: space-between; align-items: center; padding: 8px 10px; border-radius: 6px; cursor: pointer; font-size: 13px; color: var(--text); transition: background 0.15s; }
    .tbl-item:hover { background: #1f2937; }
    .tbl-cnt { font-size: 11px; color: var(--muted); background: #090d16; padding: 1px 6px; border-radius: 4px; }
    .main { flex: 1; display: flex; flex-direction: column; overflow: hidden; }
    .topbar { background: var(--panel); border-bottom: 1px solid var(--border); padding: 12px 24px; display: flex; gap: 12px; align-items: center; flex-wrap: wrap; }
    .stat-pill { background: var(--bg); border: 1px solid var(--border); border-radius: 8px; padding: 6px 12px; display: flex; flex-direction: column; min-width: 110px; }
    .stat-pill .lbl { font-size: 10px; color: var(--muted); text-transform: uppercase; }
    .stat-pill .val { font-size: 16px; font-weight: 700; color: var(--text); }
    .workspace { flex: 1; padding: 20px 24px; display: flex; flex-direction: column; gap: 14px; overflow: hidden; }
    .editor-box { background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 12px; display: flex; flex-direction: column; gap: 10px; }
    textarea { width: 100%; height: 110px; background: var(--bg); color: #e2e8f0; border: 1px solid var(--border); border-radius: 6px; padding: 12px; font-family: 'JetBrains Mono', 'Fira Code', monospace; font-size: 13.5px; resize: vertical; outline: none; }
    textarea:focus { border-color: var(--accent); }
    .toolbar { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 8px; }
    .btn-group { display: flex; gap: 8px; flex-wrap: wrap; }
    button { background: var(--accent); color: #090d16; border: none; padding: 8px 16px; border-radius: 6px; cursor: pointer; font-weight: 600; font-size: 13px; transition: opacity 0.15s; }
    button:hover { opacity: 0.9; }
    button.sec { background: #1f2937; color: var(--text); }
    button.sec:hover { background: #374151; }
    .status-bar { display: flex; justify-content: space-between; align-items: center; font-size: 12.5px; padding: 0 4px; }
    .core-tag { font-weight: 600; color: var(--accent2); }
    .results-wrap { flex: 1; background: var(--panel); border: 1px solid var(--border); border-radius: 10px; overflow: auto; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th { position: sticky; top: 0; background: #0f172a; color: var(--muted); font-weight: 600; text-align: left; padding: 10px 14px; border-bottom: 1px solid var(--border); }
    td { padding: 9px 14px; border-bottom: 1px solid var(--border); color: var(--text); font-family: 'JetBrains Mono', monospace; font-size: 12.5px; }
    tr:hover td { background: rgba(255,255,255,0.02); }
    .empty { padding: 32px; text-align: center; color: var(--muted); font-size: 13px; }
  </style>
</head>
<body>
  <aside class="sidebar">
    <div class="brand">
      <div class="brand-title">sqlite-luna</div>
      <span class="badge">DUAL-CORE</span>
    </div>
    <div class="sec-title">Tablolar</div>
    <div class="table-list" id="table-list"><div class="empty">Tablo yok</div></div>
    <div class="sec-title">Hızlı Şablonlar</div>
    <div class="btn-group" style="flex-direction:column;">
      <button class="sec" onclick="setSql('CREATE TABLE users (name, role);')">+ Örnek Tablo (users)</button>
      <button class="sec" onclick="setSql(&quot;INSERT INTO users VALUES ('Ali', 'Admin');&quot;)">+ Örnek Kayıt Ekle</button>
      <button class="sec" onclick="setSql('SELECT COUNT(*) FROM users;')">Satır Sayısı (OLAP)</button>
      <button class="sec" onclick="setSql('SHOW TABLES;')">Tüm Tablolar</button>
    </div>
  </aside>
  <main class="main">
    <header class="topbar" id="stats"></header>
    <section class="workspace">
      <div class="editor-box">
        <textarea id="sql" placeholder="SQL sorgunuzu yazın... (Çalıştırmak için Ctrl + Enter)"></textarea>
        <div class="toolbar">
          <div class="btn-group">
            <button onclick="runQuery()">▶ Çalıştır (Ctrl+Enter)</button>
            <button class="sec" onclick="setSql('')">Temizle</button>
          </div>
          <button class="sec" onclick="exportCsv()">⬇ CSV İndir</button>
        </div>
      </div>
      <div class="status-bar">
        <div id="meta">Hazır.</div>
        <div id="latency" style="color:var(--muted)"></div>
      </div>
      <div class="results-wrap" id="result"><div class="empty">Sorgu sonuçları burada görünecek.</div></div>
    </section>
  </main>
  <script>
    let lastData = null;
    function setSql(s) { document.getElementById('sql').value = s; }
    document.getElementById('sql').addEventListener('keydown', e => {
      if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') { e.preventDefault(); runQuery(); }
    });
    async function loadStats() {
      const r = await fetch('/api/stats');
      const d = await r.json();
      document.getElementById('stats').innerHTML = `
        <div class="stat-pill"><span class="lbl">Veritabanı</span><span class="val" style="font-size:13px">${d.db_path}</span></div>
        <div class="stat-pill"><span class="lbl">Tablolar</span><span class="val">${d.table_count}</span></div>
        <div class="stat-pill"><span class="lbl">Toplam Satır</span><span class="val">${d.total_rows}</span></div>
        <div class="stat-pill"><span class="lbl">OLTP Çekirdek</span><span class="val" style="color:var(--accent)">${d.oltp_queries}</span></div>
        <div class="stat-pill"><span class="lbl">OLAP Çekirdek</span><span class="val" style="color:var(--accent2)">${d.olap_queries}</span></div>
        <div class="stat-pill"><span class="lbl">WAL Yazma</span><span class="val" style="color:var(--ok)">${d.wal_writes}</span></div>
      `;
    }
    async function loadTables() {
      const r = await fetch('/api/query', { method: 'POST', body: 'SHOW TABLES;' });
      const d = await r.json();
      const el = document.getElementById('table-list');
      if (!d.rows || d.rows.length === 0) { el.innerHTML = '<div class="empty">Henüz tablo yok</div>'; return; }
      el.innerHTML = d.rows.map(row => `
        <div class="tbl-item" onclick="setSql('SELECT * FROM ${row[0]};'); runQuery();">
          <span>${row[0]}</span><span class="tbl-cnt">${row[2]}</span>
        </div>
      `).join('');
    }
    async function runQuery() {
      const sql = document.getElementById('sql').value.trim();
      if (!sql) return;
      const r = await fetch('/api/query', { method: 'POST', body: sql });
      const d = await r.json();
      lastData = d;
      document.getElementById('meta').innerHTML = `<span class="core-tag">[${d.engine_core}]</span> <span style="color:${d.ok ? 'var(--ok)' : 'var(--err)'}">${d.message}</span>`;
      document.getElementById('latency').textContent = `${d.elapsed_us} µs`;
      if (d.columns && d.columns.length > 0) {
        let h = '<table><thead><tr>' + d.columns.map(c => `<th>${c}</th>`).join('') + '</tr></thead><tbody>';
        h += d.rows.map(row => '<tr>' + row.map(cell => `<td>${cell}</td>`).join('') + '</tr>').join('');
        h += '</tbody></table>';
        document.getElementById('result').innerHTML = h;
      } else {
        document.getElementById('result').innerHTML = `<div class="empty">${d.message}</div>`;
      }
      loadStats();
      loadTables();
    }
    function exportCsv() {
      if (!lastData || !lastData.columns || lastData.columns.length === 0) return;
      const lines = [lastData.columns.join(','), ...lastData.rows.map(r => r.map(c => `"${String(c).replace(/"/g,'""')}"`).join(','))];
      const blob = new Blob([lines.join('\n')], { type: 'text/csv;charset=utf-8;' });
      const a = document.createElement('a');
      a.href = URL.createObjectURL(blob);
      a.download = 'sqlite-luna-export.csv';
      a.click();
    }
    loadStats();
    loadTables();
  </script>
</body>
</html>"#;

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out
}

fn result_to_json(r: &QueryResult) -> String {
    let cols: Vec<String> = r
        .columns
        .iter()
        .map(|c| format!("\"{}\"", json_escape(c)))
        .collect();
    let rows: Vec<String> = r
        .rows
        .iter()
        .map(|row| {
            let cells: Vec<String> = row
                .iter()
                .map(|c| format!("\"{}\"", json_escape(c)))
                .collect();
            format!("[{}]", cells.join(","))
        })
        .collect();
    format!(
        "{{\"ok\":{},\"engine_core\":\"{}\",\"elapsed_us\":{},\"message\":\"{}\",\"columns\":[{}],\"rows\":[{}]}}",
        r.ok,
        r.engine_core,
        r.elapsed_us,
        json_escape(&r.message),
        cols.join(","),
        rows.join(",")
    )
}

fn should_keep_alive(head_part: &str) -> bool {
    let first_line = head_part.lines().next().unwrap_or("");
    let is_http_1_0 = first_line.contains("HTTP/1.0");
    for line in head_part.lines().skip(1) {
        if let Some((name, val)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("connection") {
                let val_lower = val.trim().to_ascii_lowercase();
                if val_lower.split(',').any(|t| t.trim() == "close") {
                    return false;
                }
                if val_lower.split(',').any(|t| t.trim() == "keep-alive") {
                    return true;
                }
            }
        }
    }
    !is_http_1_0
}

fn handle_http(
    mut stream: TcpStream,
    engine: Arc<LunaEngine>,
    rate_map: Arc<Mutex<HashMap<String, (u32, Instant)>>>,
    replica_peers: Arc<Vec<String>>,
    workers: usize,
) {
    const MAX_BODY_SIZE: usize = 1_048_576;
    const MAX_HEADER_SIZE: usize = 65_536;
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(std::time::Duration::from_secs(5)));
    let peer_ip = stream
        .peer_addr()
        .map(|a| a.ip().to_string())
        .unwrap_or_else(|_| "unknown".into());
    let cors = "Access-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type, Authorization, X-API-Key\r\n";

    let mut raw = Vec::new();
    let mut chunk = [0u8; 8192];

    loop {
        let mut header_end = raw.windows(4).position(|w| w == b"\r\n\r\n");
        while header_end.is_none() {
            match stream.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => {
                    raw.extend_from_slice(&chunk[..n]);
                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos);
                        break;
                    }
                    if raw.len() > MAX_HEADER_SIZE {
                        let body = "{\"ok\":false,\"error\":\"WAF: Payload too large\"}";
                        let resp = format!(
                            "HTTP/1.1 413 Payload Too Large\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            cors,
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(resp.as_bytes());
                        return;
                    }
                }
                Err(_) => return,
            }
        }
        if raw.is_empty() {
            return;
        }

        let head_end_idx = header_end.unwrap_or(raw.len());
        let head_part = String::from_utf8_lossy(&raw[..head_end_idx]).into_owned();
        let content_length: usize = head_part
            .lines()
            .skip(1)
            .find_map(|l| {
                let (name, val) = l.split_once(':')?;
                if name.trim().eq_ignore_ascii_case("content-length") {
                    val.trim().parse::<usize>().ok()
                } else {
                    None
                }
            })
            .unwrap_or(0);

        if content_length > MAX_BODY_SIZE {
            WAF_BLOCKED.fetch_add(1, Ordering::Relaxed);
            let body = "{\"ok\":false,\"error\":\"WAF: Payload too large\"}";
            let resp = format!(
                "HTTP/1.1 413 Payload Too Large\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                cors,
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
            return;
        }

        let body_start = header_end.map(|pos| pos + 4).unwrap_or(raw.len());
        while raw.len().saturating_sub(body_start) < content_length {
            match stream.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    raw.extend_from_slice(&chunk[..n]);
                    if raw.len().saturating_sub(body_start) > MAX_BODY_SIZE {
                        break;
                    }
                }
            }
        }

        let body_end = if content_length > 0 {
            (body_start + content_length).min(raw.len())
        } else {
            body_start.min(raw.len())
        };
        let req = String::from_utf8_lossy(&raw[..body_end]).into_owned();
        let body_part = if body_start <= body_end {
            String::from_utf8_lossy(&raw[body_start..body_end]).into_owned()
        } else {
            String::new()
        };
        raw.drain(..body_end);

        let mut lines = head_part.lines();
        let first = lines.next().unwrap_or("");
        let parts: Vec<&str> = first.split_whitespace().collect();
        if parts.len() < 2 {
            return;
        }
        let method = parts[0];
        let path = parts[1].split('?').next().unwrap_or(parts[1]);

        HTTP_REQUESTS_TOTAL.fetch_add(1, Ordering::Relaxed);
        let keep_alive = should_keep_alive(&head_part);
        let conn_hdr = if keep_alive { "keep-alive" } else { "close" };

        if let Some((waf_status, waf_body)) = waf_check(&peer_ip, path, &req, &rate_map) {
            let resp = format!(
                "HTTP/1.1 {}\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                waf_status,
                cors,
                waf_body.len(),
                waf_body
            );
            let _ = stream.write_all(resp.as_bytes());
            return;
        }

        if method == "OPTIONS" {
            let resp = format!(
                "HTTP/1.1 204 No Content\r\n{}Connection: {}\r\n\r\n",
                cors, conn_hdr
            );
            if stream.write_all(resp.as_bytes()).is_err() || stream.flush().is_err() {
                return;
            }
            if !keep_alive {
                return;
            }
            continue;
        }

        if path.starts_with("/api/") {
            if let Ok(expected_key) = std::env::var("LUNA_API_KEY") {
                if !expected_key.is_empty() {
                    let authorized = head_part.lines().skip(1).any(|l| {
                        if let Some((hname, hval)) = l.split_once(':') {
                            let hn = hname.trim();
                            let hv = hval.trim();
                            if hn.eq_ignore_ascii_case("x-api-key") {
                                return hv == expected_key;
                            }
                            if hn.eq_ignore_ascii_case("authorization") {
                                return hv
                                    .strip_prefix("Bearer ")
                                    .map(|t| t.trim() == expected_key)
                                    .unwrap_or(false);
                            }
                        }
                        false
                    });
                    if !authorized {
                        let body = "{\"ok\":false,\"error\":\"Unauthorized\"}";
                        let resp = format!(
                            "HTTP/1.1 401 Unauthorized\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            cors,
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(resp.as_bytes());
                        return;
                    }
                }
            }
        }

        let (status, ctype, body) = if method == "GET" && path == "/" {
            ("200 OK", "text/html; charset=utf-8", WEB_HTML.to_string())
        } else if method == "GET" && path == "/metrics" {
            (
                "200 OK",
                "text/plain; version=0.0.4; charset=utf-8",
                format_metrics(&engine),
            )
        } else if method == "GET" && path == "/api/health" {
            (
                "200 OK",
                "application/json",
                format!(
                    "{{\"status\":\"ok\",\"engine\":\"sqlite-luna\",\"mode\":\"multiplayer\",\"workers\":{}}}",
                    workers
                ),
            )
        } else if method == "POST" && path == "/api/replicate" {
            let res = engine.execute_batch(&body_part);
            ("200 OK", "application/json", result_to_json(&res))
        } else if method == "GET" && path == "/api/tables" {
            let tbls = engine.list_tables();
            let items: Vec<String> = tbls
                .iter()
                .map(|(n, cols, cnt)| {
                    let c_json: Vec<String> = cols
                        .iter()
                        .map(|c| format!("\"{}\"", json_escape(c)))
                        .collect();
                    format!(
                        "{{\"name\":\"{}\",\"columns\":[{}],\"rows\":{}}}",
                        json_escape(n),
                        c_json.join(","),
                        cnt
                    )
                })
                .collect();
            (
                "200 OK",
                "application/json",
                format!("[{}]", items.join(",")),
            )
        } else if method == "GET" && path == "/api/stats" {
            let s = engine.stats();
            let json = format!(
                "{{\"db_path\":\"{}\",\"table_count\":{},\"total_rows\":{},\"oltp_queries\":{},\"olap_queries\":{},\"wal_writes\":{}}}",
                json_escape(&s.db_path),
                s.table_count,
                s.total_rows,
                s.oltp_queries,
                s.olap_queries,
                s.wal_writes
            );
            ("200 OK", "application/json", json)
        } else if method == "GET" && path == "/api/history" {
            let hist = engine.get_history();
            let items: Vec<String> = hist
                .iter()
                .rev()
                .map(|h| {
                    format!(
                        "{{\"sql\":\"{}\",\"engine_core\":\"{}\",\"elapsed_us\":{},\"ok\":{},\"message\":\"{}\"}}",
                        json_escape(&h.sql),
                        json_escape(&h.engine_core),
                        h.elapsed_us,
                        h.ok,
                        json_escape(&h.message)
                    )
                })
                .collect();
            (
                "200 OK",
                "application/json",
                format!("[{}]", items.join(",")),
            )
        } else if method == "POST" && path == "/api/query" {
            let res = engine.execute_batch(&body_part);
            if res.ok {
                replicate_to_peers(&replica_peers, &body_part);
            }
            ("200 OK", "application/json", result_to_json(&res))
        } else {
            ("404 Not Found", "text/plain", "Not Found".to_string())
        };

        let resp = format!(
            "HTTP/1.1 {}\r\n{}Content-Type: {}\r\nContent-Length: {}\r\nConnection: {}\r\n\r\n{}",
            status,
            cors,
            ctype,
            body.len(),
            conn_hdr,
            body
        );
        if stream.write_all(resp.as_bytes()).is_err() || stream.flush().is_err() {
            return;
        }
        if !keep_alive {
            return;
        }
    }
}

fn handle_tcp_client(stream: TcpStream, engine: Arc<LunaEngine>, replica_peers: Arc<Vec<String>>) {
    let Ok(cloned) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(cloned);
    let mut writer = stream;
    let expected_key = std::env::var("LUNA_API_KEY").unwrap_or_default();
    let mut authenticated = expected_key.is_empty();
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap_or(0) > 0 {
        let sql = line.trim();
        if sql.eq_ignore_ascii_case("QUIT") || sql.eq_ignore_ascii_case("EXIT") {
            break;
        }
        if !sql.is_empty() {
            if !authenticated {
                if let Some((cmd, key)) = sql.split_once(' ') {
                    if cmd.eq_ignore_ascii_case("AUTH") && key.trim() == expected_key {
                        authenticated = true;
                        let _ = writeln!(writer, "{{\"ok\":true,\"message\":\"Authenticated\"}}");
                        let _ = writer.flush();
                        line.clear();
                        continue;
                    }
                }
                let _ = writeln!(writer, "{{\"ok\":false,\"error\":\"Unauthorized\"}}");
                let _ = writer.flush();
            } else {
                let res = engine.execute_batch(sql);
                if res.ok {
                    replicate_to_peers(&replica_peers, sql);
                }
                let json = result_to_json(&res);
                let _ = writeln!(writer, "{}", json);
                let _ = writer.flush();
            }
        }
        line.clear();
    }
}

fn main() {
    START_TIME.get_or_init(Instant::now);
    let db_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "luna.db".to_string());
    let engine = Arc::new(LunaEngine::open(&db_path).expect("Failed to open database"));

    let workers = std::env::var("LUNA_WORKERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(32);
    let pool = Arc::new(ThreadPool::new(workers));

    let replica_peers = Arc::new(
        std::env::var("LUNA_REPLICA_PEERS")
            .map(|v| parse_replica_peers(&v))
            .unwrap_or_default(),
    );
    if !replica_peers.is_empty() {
        println!(
            "[sqlite-luna-server] Active Replication Peers: {:?}",
            *replica_peers
        );
    }

    if let Ok(secs_str) = std::env::var("LUNA_AUTO_BACKUP_SECS") {
        if let Ok(secs) = secs_str.parse::<u64>() {
            if secs > 0 {
                let backup_path = std::env::var("LUNA_AUTO_BACKUP_PATH")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "luna_auto_backup.db".to_string());
                let bak_engine = Arc::clone(&engine);
                thread::spawn(move || loop {
                    thread::sleep(std::time::Duration::from_secs(secs));
                    let _ = bak_engine
                        .execute(&format!("BACKUP '{}'", backup_path.replace('\'', "''")));
                });
            }
        }
    }

    let web_engine = Arc::clone(&engine);
    let web_pool = Arc::clone(&pool);
    let web_peers = Arc::clone(&replica_peers);
    let rate_map = Arc::new(Mutex::new(HashMap::<String, (u32, Instant)>::new()));
    thread::spawn(move || {
        let listener = TcpListener::bind("0.0.0.0:7432").expect("Failed to bind Web UI on 7432");
        println!(
            "[sqlite-luna-server] Web Paneli + WAF: http://127.0.0.1:7432 (workers: {})",
            workers
        );
        for stream in listener.incoming().flatten() {
            let eng = Arc::clone(&web_engine);
            let rm = Arc::clone(&rate_map);
            let peers = Arc::clone(&web_peers);
            web_pool.execute(move || handle_http(stream, eng, rm, peers, workers));
        }
    });

    let tcp_listener = TcpListener::bind("0.0.0.0:7433").expect("Failed to bind TCP on 7433");
    println!(
        "[sqlite-luna-server] TCP Sunucu: 127.0.0.1:7433 (DB: {})",
        db_path
    );
    for stream in tcp_listener.incoming().flatten() {
        let eng = Arc::clone(&engine);
        let peers = Arc::clone(&replica_peers);
        pool.execute(move || handle_tcp_client(stream, eng, peers));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_json_escape() {
        assert_eq!(json_escape("hello"), "hello");
        assert_eq!(json_escape("a\"b\\c\nd\re\tf"), "a\\\"b\\\\c\\nd\\re\\tf");
    }

    #[test]
    fn test_result_to_json() {
        let res = QueryResult {
            ok: true,
            engine_core: "OLTP",
            elapsed_us: 42,
            columns: vec!["id".into(), "name".into()],
            rows: vec![vec!["1".into(), "Alice \"A\"".into()]],
            message: "OK\nDone".into(),
        };
        let json = result_to_json(&res);
        assert!(json.contains("\"ok\":true"));
        assert!(json.contains("\"engine_core\":\"OLTP\""));
        assert!(json.contains("\"elapsed_us\":42"));
        assert!(json.contains("\"message\":\"OK\\nDone\""));
        assert!(json.contains("\"columns\":[\"id\",\"name\"]"));
        assert!(json.contains("\"rows\":[[\"1\",\"Alice \\\"A\\\"\"]]"));
    }

    #[test]
    fn test_waf_path_traversal_and_xss() {
        let rm = Mutex::new(HashMap::new());
        assert!(waf_check("127.0.0.1", "/api/query", "SELECT 1;", &rm).is_none());
        let blocked = waf_check("127.0.0.1", "/%2e%2e/etc/passwd", "", &rm);
        assert_eq!(blocked.map(|x| x.0), Some("403 Forbidden"));
        let xss = waf_check("127.0.0.1", "/%3cscript%3ealert(1)", "", &rm);
        assert_eq!(xss.map(|x| x.0), Some("403 Forbidden"));
    }

    #[test]
    fn test_waf_payload_size() {
        let rm = Mutex::new(HashMap::new());
        let big = "a".repeat(1_048_577);
        let blocked = waf_check("127.0.0.1", "/api/query", &big, &rm);
        assert_eq!(blocked.map(|x| x.0), Some("413 Payload Too Large"));
    }

    #[test]
    fn test_waf_rate_limit() {
        let rm = Mutex::new(HashMap::new());
        for _ in 0..120 {
            assert!(waf_check("10.0.0.1", "/api/health", "", &rm).is_none());
        }
        let blocked = waf_check("10.0.0.1", "/api/health", "", &rm);
        assert_eq!(blocked.map(|x| x.0), Some("429 Too Many Requests"));
    }

    #[test]
    fn test_thread_pool_execution() {
        use std::sync::atomic::AtomicUsize;
        let counter = Arc::new(AtomicUsize::new(0));
        {
            let pool = ThreadPool::new(4);
            for _ in 0..20 {
                let c = Arc::clone(&counter);
                pool.execute(move || {
                    c.fetch_add(1, Ordering::SeqCst);
                });
            }
        }
        assert_eq!(counter.load(Ordering::SeqCst), 20);
    }

    #[test]
    fn test_parse_replica_peers() {
        assert!(parse_replica_peers("").is_empty());
        assert!(parse_replica_peers(" , , ").is_empty());
        assert_eq!(
            parse_replica_peers("http://10.0.0.2:7432, https://10.0.0.3:7432/ , 10.0.0.4:7432"),
            vec!["10.0.0.2:7432", "10.0.0.3:7432", "10.0.0.4:7432"]
        );
    }

    #[test]
    fn test_metrics_output() {
        let dir = std::env::temp_dir().join(format!(
            "luna_metrics_test_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let db_path = dir.join("test.db");
        let engine = LunaEngine::open(db_path.to_str().unwrap()).unwrap();
        let _ = engine.execute("CREATE TABLE t (x);");
        let _ = engine.execute("INSERT INTO t VALUES ('a');");
        let _ = engine.execute("SELECT COUNT(*) FROM t;");

        let out = format_metrics(&engine);
        assert!(out.contains("luna_oltp_queries_total "));
        assert!(out.contains("luna_olap_queries_total "));
        assert!(out.contains("luna_wal_writes_total "));
        assert!(out.contains("luna_waf_blocked_total "));
        assert!(out.contains("luna_tables_count 1"));
        assert!(out.contains("luna_rows_total 1"));
        assert!(out.contains("luna_replication_errors_total "));
        assert!(out.contains("luna_http_requests_total "));
        assert!(out.contains("luna_uptime_seconds "));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_should_keep_alive() {
        assert!(should_keep_alive("GET / HTTP/1.1\r\nHost: localhost"));
        assert!(should_keep_alive(
            "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive"
        ));
        assert!(!should_keep_alive(
            "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close"
        ));
        assert!(!should_keep_alive(
            "POST /api/query HTTP/1.1\r\nconnection: CLOSE"
        ));
        assert!(!should_keep_alive("GET / HTTP/1.0\r\nHost: localhost"));
        assert!(should_keep_alive(
            "GET / HTTP/1.0\r\nHost: localhost\r\nConnection: keep-alive"
        ));
    }
}
