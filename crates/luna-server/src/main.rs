use luna_core::{LunaEngine, QueryResult};
use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static WAF_BLOCKED: AtomicU64 = AtomicU64::new(0);
static REPLICATION_ERRORS: AtomicU64 = AtomicU64::new(0);
static HTTP_REQUESTS_TOTAL: AtomicU64 = AtomicU64::new(0);
static START_TIME: OnceLock<Instant> = OnceLock::new();

fn uptime_seconds() -> u64 {
    START_TIME.get_or_init(Instant::now).elapsed().as_secs()
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CdcEvent {
    id: u64,
    timestamp_ms: u64,
    op: String,
    table: String,
    sql: String,
    message: String,
}

impl CdcEvent {
    fn to_json(&self) -> String {
        format!(
            "{{\"id\":{},\"timestamp_ms\":{},\"op\":\"{}\",\"table\":\"{}\",\"sql\":\"{}\",\"message\":\"{}\"}}",
            self.id,
            self.timestamp_ms,
            json_escape(&self.op),
            json_escape(&self.table),
            json_escape(&self.sql),
            json_escape(&self.message),
        )
    }

    fn to_sse(&self) -> String {
        format!("id: {}\nevent: cdc\ndata: {}\n\n", self.id, self.to_json())
    }
}

struct CdcState {
    next_id: u64,
    events: VecDeque<CdcEvent>,
}

struct CdcBroadcaster {
    capacity: usize,
    state: Mutex<CdcState>,
    notify: Condvar,
}

impl CdcBroadcaster {
    fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            capacity,
            state: Mutex::new(CdcState {
                next_id: 1,
                events: VecDeque::with_capacity(capacity),
            }),
            notify: Condvar::new(),
        }
    }

    fn publish(&self, op: &str, table: &str, sql: &str, message: &str) -> CdcEvent {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let id = guard.next_id;
        guard.next_id = guard.next_id.saturating_add(1);
        let ev = CdcEvent {
            id,
            timestamp_ms: ts,
            op: op.to_string(),
            table: table.to_string(),
            sql: sql.to_string(),
            message: message.to_string(),
        };
        if guard.events.len() >= self.capacity {
            guard.events.pop_front();
        }
        guard.events.push_back(ev.clone());
        self.notify.notify_all();
        ev
    }

    fn publish_sql(&self, sql: &str, message: &str) -> usize {
        let ops = extract_cdc_ops(sql);
        let count = ops.len();
        for (op, table, stmt) in ops {
            self.publish(&op, &table, &stmt, message);
        }
        count
    }

    #[allow(dead_code)]
    fn events_since(&self, last_id: u64) -> Vec<CdcEvent> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .events
            .iter()
            .filter(|e| e.id > last_id)
            .cloned()
            .collect()
    }

    fn wait_for_events(&self, last_id: u64, timeout: Duration) -> Vec<CdcEvent> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let (guard, _) = self
            .notify
            .wait_timeout_while(guard, timeout, |st| {
                !st.events.back().map(|e| e.id > last_id).unwrap_or(false)
            })
            .unwrap_or_else(|e| e.into_inner());
        guard
            .events
            .iter()
            .filter(|e| e.id > last_id)
            .cloned()
            .collect()
    }
}

fn clean_sql_ident(raw: &str) -> String {
    let base = raw.split('(').next().unwrap_or(raw);
    base.trim()
        .trim_matches(|c| c == '"' || c == '`' || c == '[' || c == ']' || c == ';')
        .to_string()
}

fn extract_cdc_ops(sql: &str) -> Vec<(String, String, String)> {
    let mut out = Vec::new();
    for raw_stmt in sql.split(';') {
        let stmt = raw_stmt.trim();
        if stmt.is_empty() {
            continue;
        }
        let tokens: Vec<&str> = stmt.split_whitespace().collect();
        if tokens.is_empty() {
            continue;
        }
        let first = tokens[0].to_ascii_uppercase();
        match first.as_str() {
            "INSERT" | "REPLACE" => {
                // INSERT [OR <action>] INTO <table> ...
                if let Some(into_pos) = tokens.iter().position(|t| t.eq_ignore_ascii_case("INTO")) {
                    if let Some(tbl_tok) = tokens.get(into_pos + 1) {
                        let table = clean_sql_ident(tbl_tok);
                        if !table.is_empty() {
                            out.push(("INSERT".to_string(), table, stmt.to_string()));
                        }
                    }
                }
            }
            "UPDATE" => {
                // UPDATE [OR <action>] <table> SET ...
                let tbl_idx = if tokens
                    .get(1)
                    .map(|t| t.eq_ignore_ascii_case("OR"))
                    .unwrap_or(false)
                {
                    3
                } else {
                    1
                };
                if let Some(tbl_tok) = tokens.get(tbl_idx) {
                    let table = clean_sql_ident(tbl_tok);
                    if !table.is_empty() {
                        out.push(("UPDATE".to_string(), table, stmt.to_string()));
                    }
                }
            }
            "DELETE" => {
                // DELETE FROM <table> ...
                if let Some(from_pos) = tokens.iter().position(|t| t.eq_ignore_ascii_case("FROM")) {
                    if let Some(tbl_tok) = tokens.get(from_pos + 1) {
                        let table = clean_sql_ident(tbl_tok);
                        if !table.is_empty() {
                            out.push(("DELETE".to_string(), table, stmt.to_string()));
                        }
                    }
                }
            }
            _ => {}
        }
    }
    out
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
            if trimmed.to_ascii_lowercase().starts_with("https://") {
                eprintln!(
                    "[sqlite-luna-server] Refusing to silently downgrade HTTPS replica peer '{}' to plaintext HTTP (TLS not supported by std-only client).",
                    trimmed
                );
                return None;
            }
            let without_scheme = trimmed.strip_prefix("http://").unwrap_or(trimmed);
            let host_port = without_scheme.split('/').next().unwrap_or("").trim();
            if host_port.is_empty() {
                None
            } else {
                Some(host_port.to_string())
            }
        })
        .collect()
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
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
            || upper.starts_with("EXECUTE")
            || upper.starts_with("BEGIN")
            || upper.starts_with("COMMIT")
            || upper.starts_with("ROLLBACK")
    })
}

const REPLICATION_QUEUE_CAPACITY: usize = 1024;

fn get_or_spawn_peer_sender(peer: &str) -> mpsc::SyncSender<String> {
    static PEER_QUEUES: OnceLock<Mutex<HashMap<String, mpsc::SyncSender<String>>>> =
        OnceLock::new();
    let map = PEER_QUEUES.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(tx) = guard.get(peer) {
        return tx.clone();
    }
    let (tx, rx) = mpsc::sync_channel::<String>(REPLICATION_QUEUE_CAPACITY);
    let peer_owned = peer.to_string();
    thread::spawn(move || {
        let backoff_ms = [50u64, 150, 300];
        while let Ok(sql) = rx.recv() {
            let api_key = std::env::var("LUNA_API_KEY").ok().filter(|k| !k.is_empty());
            let mut delivered = false;
            for attempt in 0..=backoff_ms.len() {
                let ok = (|| -> std::io::Result<bool> {
                    let mut stream = TcpStream::connect(&peer_owned)?;
                    let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(3)));
                    let _ = stream.set_write_timeout(Some(std::time::Duration::from_secs(3)));
                    let auth_hdr = match &api_key {
                        Some(k) => format!("X-API-Key: {}\r\n", k),
                        None => String::new(),
                    };
                    let req = format!(
                        "POST /api/replicate HTTP/1.1\r\nHost: {}\r\nContent-Type: text/plain\r\n{}Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                        peer_owned,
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
                if matches!(ok, Ok(true)) {
                    delivered = true;
                    break;
                }
                if attempt < backoff_ms.len() {
                    thread::sleep(std::time::Duration::from_millis(backoff_ms[attempt]));
                }
            }
            if !delivered {
                REPLICATION_ERRORS.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
    guard.insert(peer.to_string(), tx.clone());
    tx
}

fn replicate_to_peers(peers: &[String], sql: &str) {
    if peers.is_empty() || !is_mutating_sql(sql) {
        return;
    }
    for peer in peers {
        let tx = get_or_spawn_peer_sender(peer);
        if tx.send(sql.to_string()).is_err() {
            REPLICATION_ERRORS.fetch_add(1, Ordering::Relaxed);
        }
    }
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

    // 3. Per-IP Rate Limiter (max 120 req / 10 sec) with bounded map pruning & hard cap
    if let Ok(mut map) = rate_map.lock() {
        let now = Instant::now();
        if map.len() > 1000 {
            map.retain(|_, v| now.duration_since(v.1).as_secs() < 10);
        }
        if map.len() >= 10_000 && !map.contains_key(ip) {
            map.clear();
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
<html lang="tr" data-bs-theme="dark">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>sqlite-luna Studio</title>
  <link href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/css/bootstrap.min.css" rel="stylesheet">
  <link href="https://cdn.jsdelivr.net/npm/bootstrap-icons@1.11.3/font/bootstrap-icons.min.css" rel="stylesheet">
  <style>
    :root {
      --luna-glow: rgba(13,110,253,.14);
    }
    body { height: 100vh; overflow: hidden; display: flex; flex-direction: column; }
    .app-shell { flex: 1; display: flex; overflow: hidden; min-height: 0; }
    .sidebar { width: 280px; min-width: 280px; display: flex; flex-direction: column; border-right: 1px solid var(--bs-border-color); }
    .table-tree { flex: 1; overflow-y: auto; }
    .tree-item { cursor: pointer; border-radius: .45rem; padding: .45rem .65rem; transition: all .12s ease; }
    .tree-item:hover { background: var(--bs-tertiary-bg); transform: translateX(2px); }
    .tree-item.active { background: linear-gradient(90deg, #0d6efd, #3b82f6); color: #fff; box-shadow: 0 2px 8px rgba(13,110,253,.35); }
    .tree-item.active .badge { background: rgba(255,255,255,.22) !important; color: #fff !important; }
    .main-area { flex: 1; display: flex; flex-direction: column; min-width: 0; overflow: hidden; }
    .pane-scroll { flex: 1; overflow: auto; }
    .mono { font-family: ui-monospace, SFMono-Regular, "JetBrains Mono", Menlo, Consolas, monospace; font-size: .83rem; }
    .sql-editor { min-height: 155px; resize: vertical; line-height: 1.45; }
    .history-item { cursor: pointer; }
    .history-item:hover { background: var(--bs-tertiary-bg); }
    .stat-card { border-left: 4px solid var(--bs-primary); transition: transform .12s ease; }
    .stat-card:hover { transform: translateY(-2px); }
    .stat-card.warn { border-left-color: var(--bs-warning); }
    .stat-card.succ { border-left-color: var(--bs-success); }
    .stat-card.info { border-left-color: var(--bs-info); }
    .table-sticky th { position: sticky; top: 0; z-index: 2; }
    .sortable-th { cursor: pointer; user-select: none; }
    .sortable-th:hover { color: var(--bs-primary); }
    .snippet-chip { cursor: pointer; transition: all .12s; }
    .snippet-chip:hover { transform: translateY(-1px); }
  </style>
</head>
<body class="bg-body-tertiary">

  <!-- Navbar -->
  <nav class="navbar navbar-expand bg-body border-bottom px-3 py-2 flex-shrink-0 shadow-sm">
    <span class="navbar-brand fw-bold d-flex align-items-center gap-2 mb-0 me-3">
      <i class="bi bi-database-fill-gear text-warning fs-5"></i>
      <span>sqlite<span class="text-warning">Luna</span></span>
      <span class="badge bg-primary-subtle text-primary-emphasis border border-primary-subtle fw-semibold" style="font-size:.65rem;">STUDIO PRO</span>
    </span>
    <div class="d-none d-md-flex align-items-center small text-body-secondary gap-1" id="breadcrumb-text">
      <i class="bi bi-hdd-network"></i> <span>127.0.0.1</span>
    </div>
    <div class="ms-auto d-flex align-items-center gap-2">
      <div class="form-check form-switch mb-0 me-2 d-none d-lg-flex align-items-center gap-1 small text-body-secondary" title="5 saniyede bir otomatik yenile">
        <input class="form-check-input" type="checkbox" id="auto-refresh-toggle" onchange="toggleAutoRefresh()">
        <label class="form-check-label" for="auto-refresh-toggle">Canlı</label>
      </div>
      <span class="badge rounded-pill text-bg-secondary" id="cluster-badge"><i class="bi bi-diagram-3 me-1"></i>standalone</span>
      <button class="btn btn-sm btn-outline-secondary" onclick="toggleTheme()" title="Tema Değiştir">
        <i class="bi bi-sun-fill" id="theme-icon"></i>
      </button>
      <button class="btn btn-sm btn-outline-warning" onclick="configureApiKey()" title="API Anahtarı (LUNA_API_KEY)">
        <i class="bi bi-key-fill"></i>
      </button>
      <button class="btn btn-sm btn-outline-secondary" onclick="openSettingsModal()" title="Panel Ayarları">
        <i class="bi bi-gear-fill"></i>
      </button>
      <button class="btn btn-sm btn-outline-primary" onclick="refreshAll()" title="Yenile">
        <i class="bi bi-arrow-clockwise"></i>
      </button>
    </div>
  </nav>

  <div class="app-shell">
    <!-- Sidebar -->
    <aside class="sidebar bg-body p-2 gap-2">
      <div class="d-flex gap-2">
        <button class="btn btn-sm btn-outline-secondary flex-fill" onclick="goHome()"><i class="bi bi-house-door me-1"></i>Ana Sayfa</button>
        <button class="btn btn-sm btn-primary flex-fill" onclick="openNewTableModal()"><i class="bi bi-plus-lg me-1"></i>Yeni Tablo</button>
      </div>

      <!-- Multi-DB Switcher -->
      <div class="input-group input-group-sm">
        <span class="input-group-text" title="Aktif Veritabanı"><i class="bi bi-database text-warning"></i></span>
        <select id="db-select" class="form-select mono" onchange="switchDatabase(this.value)" title="Veritabanı Değiştir"></select>
        <button class="btn btn-outline-warning" onclick="openNewDbModal()" title="Yeni Veritabanı"><i class="bi bi-plus-lg"></i></button>
        <button class="btn btn-outline-danger" onclick="deleteActiveDatabase()" title="Seçili Veritabanını Sil"><i class="bi bi-trash"></i></button>
      </div>

      <div class="input-group input-group-sm">
        <span class="input-group-text"><i class="bi bi-search"></i></span>
        <input id="tbl-filter" type="text" class="form-control" placeholder="Tablo filtrele..." oninput="renderTableTree()">
      </div>

      <div class="d-flex align-items-center justify-content-between px-1 small fw-semibold text-body-secondary">
        <span class="text-truncate"><i class="bi bi-folder2-open me-1"></i><span id="db-name-label">luna.db</span></span>
        <span class="badge text-bg-secondary" id="db-tbl-count">0</span>
      </div>
      <div class="table-tree d-flex flex-column gap-1" id="table-tree"></div>
    </aside>

    <!-- Main Area -->
    <main class="main-area">
      <!-- Tabs -->
      <div class="bg-body border-bottom px-3 pt-2 flex-shrink-0">
        <ul class="nav nav-tabs border-bottom-0 flex-wrap" id="studio-tabs">
          <li class="nav-item"><button class="nav-link active text-nowrap" data-tab="browse" onclick="switchTab('browse')"><i class="bi bi-table me-1"></i>Gözat</button></li>
          <li class="nav-item"><button class="nav-link text-nowrap" data-tab="structure" onclick="switchTab('structure')"><i class="bi bi-diagram-2 me-1"></i>Yapı</button></li>
          <li class="nav-item"><button class="nav-link text-nowrap" data-tab="sql" onclick="switchTab('sql')"><i class="bi bi-terminal me-1"></i>SQL</button></li>
          <li class="nav-item"><button class="nav-link text-nowrap" data-tab="insert" onclick="switchTab('insert')"><i class="bi bi-plus-square me-1"></i>Ekle</button></li>
          <li class="nav-item"><button class="nav-link text-nowrap" data-tab="search" onclick="switchTab('search')"><i class="bi bi-funnel me-1"></i>Ara</button></li>
          <li class="nav-item"><button class="nav-link text-nowrap" data-tab="import" onclick="switchTab('import')"><i class="bi bi-upload me-1"></i>İçe Aktar</button></li>
          <li class="nav-item"><button class="nav-link text-nowrap" data-tab="export" onclick="switchTab('export')"><i class="bi bi-download me-1"></i>Dışa Aktar</button></li>
          <li class="nav-item"><button class="nav-link text-nowrap" data-tab="cluster" onclick="switchTab('cluster')"><i class="bi bi-hdd-stack me-1"></i>Küme &amp; Pager</button></li>
          <li class="nav-item"><button class="nav-link text-nowrap" data-tab="perf" onclick="switchTab('perf')"><i class="bi bi-speedometer2 me-1"></i>Performans</button></li>
          <li class="nav-item"><button class="nav-link text-nowrap" data-tab="schema" onclick="switchTab('schema')"><i class="bi bi-bounding-box me-1"></i>Şema &amp; ER</button></li>
          <li class="nav-item"><button class="nav-link text-nowrap" data-tab="stream" onclick="switchTab('stream')"><i class="bi bi-broadcast me-1"></i>Canlı Akış</button></li>
        </ul>
      </div>

      <!-- Content -->
      <div class="pane-scroll p-3">
        <div id="banner"></div>

        <!-- BROWSE -->
        <section id="pane-browse">
          <div class="row g-2 mb-3" id="stats-grid"></div>
          <div class="card shadow-sm">
            <div class="card-header d-flex flex-wrap align-items-center justify-content-between gap-2">
              <span class="fw-semibold" id="browse-title"><i class="bi bi-grid-3x3-gap me-1"></i>Tablolar</span>
              <div class="d-flex flex-wrap align-items-center gap-2">
                <div id="browse-pager-controls" class="d-none align-items-center gap-2">
                  <select id="page-size" class="form-select form-select-sm mono" style="width:82px;" onchange="browsePage=0;refreshBrowse()">
                    <option value="25">25</option>
                    <option value="50" selected>50</option>
                    <option value="100">100</option>
                    <option value="200">200</option>
                  </select>
                  <div class="btn-group btn-group-sm">
                    <button class="btn btn-outline-secondary" onclick="prevPage()"><i class="bi bi-chevron-left"></i></button>
                    <span class="btn btn-outline-secondary disabled mono" id="page-indicator">1</span>
                    <button class="btn btn-outline-secondary" onclick="nextPage()"><i class="bi bi-chevron-right"></i></button>
                  </div>
                </div>
                <button class="btn btn-sm btn-outline-warning" id="btn-explain-tbl" onclick="explainSelectedTable()" style="display:none;"><i class="bi bi-diagram-3 me-1"></i>EXPLAIN</button>
                <button class="btn btn-sm btn-outline-danger" id="btn-drop-tbl" onclick="dropSelectedTable()" style="display:none;"><i class="bi bi-trash me-1"></i>Tabloyu Sil</button>
                <button class="btn btn-sm btn-primary" onclick="refreshBrowse()"><i class="bi bi-arrow-clockwise me-1"></i>Yenile</button>
              </div>
            </div>
            <div class="card-body p-0 table-responsive" id="browse-body"></div>
          </div>
        </section>

        <!-- STRUCTURE -->
        <section id="pane-structure" class="d-none">
          <div class="card shadow-sm mb-3">
            <div class="card-header fw-semibold" id="struct-title"><i class="bi bi-diagram-2 me-1"></i>Tablo Yapısı</div>
            <div class="card-body p-0 table-responsive" id="struct-body"><div class="p-3 text-body-secondary">Soldan bir tablo seçin.</div></div>
          </div>
          <div class="card shadow-sm">
            <div class="card-header fw-semibold"><i class="bi bi-tools me-1"></i>Kolon &amp; İndeks Yönetimi</div>
            <div class="card-body">
              <div class="row g-2 align-items-center">
                <div class="col-lg-5">
                  <div class="input-group input-group-sm">
                    <span class="input-group-text">Yeni Kolon</span>
                    <input id="alter-col-name" type="text" class="form-control mono" placeholder="email">
                    <button class="btn btn-primary" onclick="addColumn()"><i class="bi bi-plus-lg me-1"></i>Ekle</button>
                  </div>
                </div>
                <div class="col-lg-7">
                  <div class="input-group input-group-sm">
                    <select id="idx-type" class="form-select mono" style="max-width:130px;">
                      <option value="INDEX">INDEX</option>
                      <option value="VECTOR INDEX">VECTOR (HNSW)</option>
                      <option value="FTS INDEX">FTS (BM25)</option>
                    </select>
                    <input id="idx-col-name" type="text" class="form-control mono" placeholder="kolon_adi">
                    <button class="btn btn-outline-info" onclick="createIndex()"><i class="bi bi-lightning-charge me-1"></i>İndeks Oluştur</button>
                  </div>
                </div>
              </div>
            </div>
          </div>
        </section>

        <!-- SQL -->
        <section id="pane-sql" class="d-none">
          <div class="card shadow-sm mb-3">
            <div class="card-header d-flex justify-content-between align-items-center">
              <span class="fw-semibold"><i class="bi bi-terminal me-1"></i>SQL Sorgu Editörü</span>
              <span class="small text-body-secondary">Kısayol: <kbd>Ctrl</kbd> + <kbd>Enter</kbd></span>
            </div>
            <div class="card-body">
              <div class="d-flex flex-wrap gap-1 mb-2" id="snippet-bar"></div>
              <textarea id="sql-input" class="form-control mono sql-editor mb-2" placeholder="SELECT * FROM tablo LIMIT 50;"></textarea>
              <div class="d-flex flex-wrap gap-2">
                <button class="btn btn-sm btn-primary" onclick="runSqlEditor()"><i class="bi bi-play-fill me-1"></i>Çalıştır</button>
                <button class="btn btn-sm btn-outline-warning" onclick="explainSqlEditor()"><i class="bi bi-diagram-3 me-1"></i>EXPLAIN</button>
                <button class="btn btn-sm btn-outline-info" onclick="saveCurrentQuery()"><i class="bi bi-bookmark-plus me-1"></i>Kaydet (.db)</button>
                <button class="btn btn-sm btn-outline-secondary" onclick="document.getElementById('sql-input').value=''">Temizle</button>
                <button class="btn btn-sm btn-outline-success ms-auto" onclick="exportLast('csv')"><i class="bi bi-filetype-csv me-1"></i>CSV İndir</button>
              </div>
            </div>
          </div>
          <div class="card shadow-sm mb-3">
            <div class="card-header d-flex justify-content-between align-items-center">
              <span class="fw-semibold">Sorgu Sonucu</span>
              <span id="sql-latency" class="badge text-bg-secondary mono"></span>
            </div>
            <div class="card-body p-0 table-responsive" id="sql-result"><div class="p-3 text-body-secondary">Henüz sorgu çalıştırılmadı.</div></div>
          </div>
          <div class="row g-3">
            <div class="col-lg-6">
              <div class="card shadow-sm h-100">
                <div class="card-header d-flex justify-content-between align-items-center">
                  <span class="fw-semibold"><i class="bi bi-bookmarks-fill text-info me-1"></i>Kayıtlı Sorgular (.db)</span>
                  <button class="btn btn-sm btn-outline-secondary py-0" onclick="loadSavedQueries()"><i class="bi bi-arrow-clockwise"></i></button>
                </div>
                <div class="list-group list-group-flush" id="saved-queries-list" style="max-height:200px;overflow:auto;"><div class="p-3 text-body-secondary small">Henüz kayıtlı sorgu yok.</div></div>
              </div>
            </div>
            <div class="col-lg-6">
              <div class="card shadow-sm h-100">
                <div class="card-header d-flex justify-content-between align-items-center">
                  <span class="fw-semibold"><i class="bi bi-clock-history me-1"></i>Sorgu Geçmişi</span>
                  <button class="btn btn-sm btn-outline-secondary py-0" onclick="clearHistory()">Temizle</button>
                </div>
                <div class="list-group list-group-flush" id="sql-history" style="max-height:200px;overflow:auto;"></div>
              </div>
            </div>
          </div>
        </section>

        <!-- INSERT -->
        <section id="pane-insert" class="d-none">
          <div class="card shadow-sm">
            <div class="card-header fw-semibold" id="insert-title"><i class="bi bi-plus-square me-1"></i>Kayıt Ekle</div>
            <div class="card-body" id="insert-body"><span class="text-body-secondary">Soldan bir tablo seçin.</span></div>
          </div>
        </section>

        <!-- SEARCH -->
        <section id="pane-search" class="d-none">
          <div class="card shadow-sm mb-3">
            <div class="card-header fw-semibold" id="search-title"><i class="bi bi-funnel me-1"></i>Tabloda Ara</div>
            <div class="card-body">
              <div class="row g-2 align-items-end" id="search-form"></div>
              <div class="d-flex gap-2 mt-3">
                <button class="btn btn-sm btn-primary" onclick="runSearch()"><i class="bi bi-search me-1"></i>Ara</button>
                <button class="btn btn-sm btn-outline-secondary" onclick="resetSearch()">Sıfırla</button>
              </div>
            </div>
          </div>
          <div class="card shadow-sm">
            <div class="card-header fw-semibold">Arama Sonuçları</div>
            <div class="card-body p-0 table-responsive" id="search-result"><div class="p-3 text-body-secondary">Arama yapmak için filtre girin.</div></div>
          </div>
        </section>

        <!-- IMPORT / BATCH PROCESSING -->
        <section id="pane-import" class="d-none">
          <div class="card shadow-sm mb-3" id="import-wizard-card">
            <div class="card-header d-flex flex-wrap justify-content-between align-items-center gap-2">
              <span class="fw-semibold"><i class="bi bi-magic me-1"></i>CSV / JSON Import Wizard</span>
              <span class="badge text-bg-info mono" id="wizard-summary-badge">hazır</span>
            </div>
            <div class="card-body">
              <div class="row g-2 mb-2 align-items-end">
                <div class="col-md-5">
                  <label class="form-label small fw-semibold mb-1" for="wizard-file">.csv veya .json dosyası yükleyin</label>
                  <input type="file" id="wizard-file" accept=".csv,.json,.txt" class="form-control form-control-sm">
                </div>
                <div class="col-md-4">
                  <label class="form-label small fw-semibold mb-1" for="wizard-table">Hedef Tablo Adı</label>
                  <input type="text" id="wizard-table" class="form-control form-control-sm mono" value="imported_data" placeholder="imported_data">
                </div>
                <div class="col-md-3">
                  <label class="form-label small fw-semibold mb-1" for="wizard-format">Format</label>
                  <select id="wizard-format" class="form-select form-select-sm mono">
                    <option value="auto" selected>Otomatik (CSV / JSON)</option>
                    <option value="csv">CSV</option>
                    <option value="json">JSON Dizisi</option>
                  </select>
                </div>
              </div>
              <textarea id="wizard-input" class="form-control mono sql-editor mb-2" rows="5" placeholder="name,age,role&#10;Ali,30,Admin&#10;Veli,25,User&#10;&#10;veya JSON dizisi: [{&quot;name&quot;:&quot;Ali&quot;,&quot;age&quot;:30}]"></textarea>
              <div class="d-flex flex-wrap align-items-center gap-2 mb-2">
                <button type="button" class="btn btn-sm btn-outline-primary" data-action="wizard-preview"><i class="bi bi-eye me-1"></i>Önizle (İlk 5 Satır)</button>
                <button type="button" class="btn btn-sm btn-success" data-action="wizard-import" id="wizard-import-btn"><i class="bi bi-database-add me-1"></i>Tablo Oluştur &amp; İçe Aktar (/api/batch)</button>
                <button type="button" class="btn btn-sm btn-outline-secondary" data-action="wizard-clear"><i class="bi bi-x-circle me-1"></i>Temizle</button>
                <span class="small text-body-secondary mono" id="wizard-status"></span>
              </div>
              <div id="wizard-preview-wrap" class="d-none">
                <div class="small text-body-secondary mb-1" id="wizard-cols-info"></div>
                <div class="table-responsive border rounded">
                  <table class="table table-sm table-striped table-hover mb-0 mono small" id="wizard-preview-table"></table>
                </div>
              </div>
            </div>
          </div>

          <div class="card shadow-sm">
            <div class="card-header d-flex justify-content-between align-items-center">
              <span class="fw-semibold"><i class="bi bi-layers me-1"></i>Batch Processing &amp; SQL İçe Aktar</span>
              <span class="badge text-bg-primary mono" id="batch-speed-badge">hazır</span>
            </div>
            <div class="card-body">
              <div class="row g-2 mb-2 align-items-end">
                <div class="col-md-7">
                  <label class="form-label small fw-semibold mb-1">.sql dosyası seçin veya aşağıya yapıştırın</label>
                  <input type="file" id="import-file" accept=".sql,.txt" class="form-control form-control-sm" onchange="loadImportFile(this)">
                </div>
                <div class="col-md-5">
                  <label class="form-label small fw-semibold mb-1">Batch Chunk Boyutu</label>
                  <select id="batch-chunk-size" class="form-select form-select-sm mono">
                    <option value="100">100 komut / batch</option>
                    <option value="500" selected>500 komut / batch</option>
                    <option value="1000">1.000 komut / batch</option>
                    <option value="5000">5.000 komut / batch</option>
                  </select>
                </div>
              </div>
              <textarea id="import-sql" class="form-control mono sql-editor mb-2" placeholder="CREATE TABLE demo (ad, rol);&#10;INSERT INTO demo VALUES ('Ali', 'Admin');"></textarea>
              <div class="d-flex flex-wrap align-items-center gap-2 mb-2">
                <button class="btn btn-sm btn-primary" onclick="runImport()"><i class="bi bi-play-circle me-1"></i>Batch Çalıştır (/api/batch)</button>
                <span class="small text-body-secondary mono" id="batch-status"></span>
              </div>
              <div class="progress d-none" style="height:20px;" id="batch-progress-wrap">
                <div class="progress-bar progress-bar-striped progress-bar-animated bg-success fw-bold" id="batch-progress-bar" style="width:0%">0%</div>
              </div>
            </div>
          </div>
        </section>

        <!-- PERFORMANCE / PROFILER -->
        <section id="pane-perf" class="d-none">
          <div class="row g-2 mb-3">
            <div class="col-6 col-lg-3"><div class="card stat-card shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">P50 Gecikme</div><div class="fs-4 fw-bold mono" id="perf-p50">-</div></div></div></div>
            <div class="col-6 col-lg-3"><div class="card stat-card warn shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">P95 Gecikme</div><div class="fs-4 fw-bold mono" id="perf-p95">-</div></div></div></div>
            <div class="col-6 col-lg-3"><div class="card stat-card info shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">P99 Gecikme</div><div class="fs-4 fw-bold mono" id="perf-p99">-</div></div></div></div>
            <div class="col-6 col-lg-3"><div class="card stat-card succ shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">Toplam Ölçüm</div><div class="fs-4 fw-bold mono" id="perf-count">0</div></div></div></div>
          </div>

          <div class="card shadow-sm mb-3">
            <div class="card-header d-flex flex-wrap justify-content-between align-items-center gap-2">
              <span class="fw-semibold"><i class="bi bi-graph-up me-1"></i>Sorgu Gecikme Grafiği (Sparkline)</span>
              <div class="d-flex gap-2">
                <button class="btn btn-sm btn-warning" onclick="runMiniBenchmark()"><i class="bi bi-lightning-charge-fill me-1"></i>Mini Benchmark (100x)</button>
                <button class="btn btn-sm btn-outline-secondary" onclick="clearPerfSamples()">Sıfırla</button>
              </div>
            </div>
            <div class="card-body">
              <div id="perf-sparkline" class="mono small text-body-secondary">Henüz sorgu ölçümü yok.</div>
              <div id="bench-result" class="mt-2 small"></div>
            </div>
          </div>

          <div class="row g-3 mb-3">
            <div class="col-lg-5">
              <div class="card shadow-sm h-100">
                <div class="card-header fw-semibold"><i class="bi bi-hdd me-1"></i>Dosya &amp; Bellek Görünürlüğü</div>
                <div class="card-body" id="perf-storage-body"><span class="text-body-secondary small">Yükleniyor...</span></div>
              </div>
            </div>
            <div class="col-lg-7">
              <div class="card shadow-sm h-100">
                <div class="card-header fw-semibold"><i class="bi bi-tortoise me-1"></i>En Yavaş Sorgular (Slow Query Log)</div>
                <div class="card-body p-0 table-responsive" id="perf-slow-body"><div class="p-3 text-body-secondary small">Kayıt yok.</div></div>
              </div>
            </div>
          </div>

          <div class="card shadow-sm">
            <div class="card-header d-flex justify-content-between align-items-center">
              <span class="fw-semibold"><i class="bi bi-lightning-fill text-info me-1"></i>MVCC LRU Sorgu Önbelleği</span>
              <button class="btn btn-sm btn-outline-danger py-0" onclick="clearQueryCache()"><i class="bi bi-trash me-1"></i>Önbelleği Temizle</button>
            </div>
            <div class="card-body p-0 table-responsive" id="perf-cache-body"><div class="p-3 text-body-secondary small">Yükleniyor...</div></div>
          </div>
        </section>

        <!-- SCHEMA & ER DIAGRAM -->
        <section id="pane-schema" class="d-none">
          <div class="card shadow-sm mb-3">
            <div class="card-header d-flex justify-content-between align-items-center">
              <span class="fw-semibold"><i class="bi bi-bounding-box text-warning me-1"></i>Canlı ER Diyagramı (FOREIGN KEY İlişkileri)</span>
              <button class="btn btn-sm btn-outline-primary py-0" onclick="loadSchemaTab()"><i class="bi bi-arrow-clockwise me-1"></i>Yenile</button>
            </div>
            <div class="card-body overflow-auto" id="er-diagram-wrap"><div class="text-body-secondary small">Yükleniyor...</div></div>
          </div>
          <div class="row g-3">
            <div class="col-lg-6">
              <div class="card shadow-sm h-100">
                <div class="card-header fw-semibold"><i class="bi bi-lightning-charge text-info me-1"></i>İndeksler (BTREE / HNSW / BM25)</div>
                <div class="card-body p-0 table-responsive" id="schema-indexes-body"><div class="p-3 text-body-secondary small">İndeks yok.</div></div>
              </div>
            </div>
            <div class="col-lg-6">
              <div class="card shadow-sm h-100">
                <div class="card-header fw-semibold"><i class="bi bi-eye text-success me-1"></i>Görünümler (VIEW)</div>
                <div class="card-body p-0 table-responsive" id="schema-views-body"><div class="p-3 text-body-secondary small">Görünüm yok.</div></div>
              </div>
            </div>
          </div>
        </section>

        <!-- LIVE TAIL (CDC STREAM) -->
        <section id="pane-stream" class="d-none">
          <div class="card shadow-sm">
            <div class="card-header d-flex flex-wrap justify-content-between align-items-center gap-2">
              <div class="d-flex align-items-center gap-2">
                <span class="fw-semibold"><i class="bi bi-broadcast text-danger me-1"></i>Canlı CDC Akışı (SSE /api/stream)</span>
                <span id="cdc-status-badge" class="badge text-bg-secondary">Bağlı Değil</span>
                <span id="cdc-count-badge" class="badge text-bg-dark border border-secondary">0 olay</span>
              </div>
              <div class="d-flex flex-wrap align-items-center gap-2">
                <input id="cdc-filter-table" class="form-control form-control-sm" style="width:160px" placeholder="Tablo filtresi..." oninput="renderCdcFeed()">
                <select id="cdc-filter-op" class="form-select form-select-sm" style="width:120px" onchange="renderCdcFeed()">
                  <option value="">Tüm İşlemler</option>
                  <option value="INSERT">INSERT</option>
                  <option value="UPDATE">UPDATE</option>
                  <option value="DELETE">DELETE</option>
                </select>
                <button id="cdc-toggle-btn" class="btn btn-sm btn-success" onclick="toggleCdcStream()"><i class="bi bi-play-fill me-1"></i>Başlat</button>
                <button class="btn btn-sm btn-outline-secondary" onclick="clearCdcFeed()"><i class="bi bi-trash me-1"></i>Temizle</button>
              </div>
            </div>
            <div class="card-body p-0 table-responsive" style="max-height:520px;overflow-y:auto">
              <table class="table table-sm table-hover align-middle mb-0">
                <thead class="table-dark sticky-top">
                  <tr>
                    <th style="width:70px">ID</th>
                    <th style="width:105px">Zaman</th>
                    <th style="width:95px">İşlem</th>
                    <th style="width:140px">Tablo</th>
                    <th>SQL</th>
                    <th style="width:180px">Sonuç</th>
                  </tr>
                </thead>
                <tbody id="cdc-feed-body">
                  <tr><td colspan="6" class="text-center text-body-secondary py-4 small">Henüz CDC olayı yok. INSERT / UPDATE / DELETE çalıştırıldığında burada canlı görünür.</td></tr>
                </tbody>
              </table>
            </div>
          </div>
        </section>

        <!-- EXPORT -->
        <section id="pane-export" class="d-none">
          <div class="card shadow-sm">
            <div class="card-header fw-semibold"><i class="bi bi-download me-1"></i>Dışa Aktar</div>
            <div class="card-body">
              <p class="text-body-secondary small">Son sorgu sonucunu veya seçili tabloyu istediğiniz formatta indirin.</p>
              <div class="d-flex flex-wrap gap-2">
                <button class="btn btn-primary" onclick="exportLast('csv')"><i class="bi bi-filetype-csv me-1"></i>CSV İndir</button>
                <button class="btn btn-outline-info" onclick="exportLast('json')"><i class="bi bi-filetype-json me-1"></i>JSON İndir</button>
                <button class="btn btn-outline-warning" onclick="exportLast('sql')"><i class="bi bi-filetype-sql me-1"></i>SQL INSERT İndir</button>
              </div>
            </div>
          </div>
        </section>

        <!-- CLUSTER & PAGER -->
        <section id="pane-cluster" class="d-none">
          <div class="row g-2 mb-3" id="cluster-grid"></div>
          <div class="card shadow-sm mb-3">
            <div class="card-header fw-semibold"><i class="bi bi-activity me-1"></i>OLTP / OLAP İş Yükü Dağılımı</div>
            <div class="card-body">
              <div class="progress" style="height:22px;" id="workload-bar"></div>
              <div class="d-flex justify-content-between small text-body-secondary mt-2" id="workload-legend"></div>
            </div>
          </div>
          <div class="card shadow-sm">
            <div class="card-header d-flex flex-wrap justify-content-between align-items-center gap-2">
              <span class="fw-semibold"><i class="bi bi-hdd-stack me-1"></i>4 KB Pager, Checkpoint &amp; Backup</span>
              <div class="d-flex gap-2">
                <button class="btn btn-sm btn-outline-success" onclick="runBackup()"><i class="bi bi-archive me-1"></i>BACKUP Al</button>
                <button class="btn btn-sm btn-warning" onclick="runCheckpoint()"><i class="bi bi-save2 me-1"></i>CHECKPOINT</button>
                <button class="btn btn-sm btn-outline-secondary" onclick="loadClusterAndPager()"><i class="bi bi-arrow-clockwise"></i></button>
              </div>
            </div>
            <div class="card-body p-0 table-responsive" id="pager-body"></div>
          </div>
        </section>
      </div>
    </main>
  </div>

  <!-- Toast Container -->
  <div class="toast-container position-fixed bottom-0 end-0 p-3" id="toast-container"></div>

  <!-- New Table Modal -->
  <div class="modal fade" id="newTableModal" tabindex="-1">
    <div class="modal-dialog modal-dialog-centered">
      <div class="modal-content">
        <div class="modal-header">
          <h6 class="modal-title fw-bold"><i class="bi bi-table me-1"></i>Yeni Tablo Oluştur</h6>
          <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
        </div>
        <div class="modal-body">
          <div class="mb-3">
            <label class="form-label small fw-semibold">Tablo Adı</label>
            <input id="new-tbl-name" type="text" class="form-control mono" placeholder="users">
          </div>
          <div class="mb-1">
            <label class="form-label small fw-semibold">Kolonlar (virgülle ayırın)</label>
            <input id="new-tbl-cols" type="text" class="form-control mono" value="name, email, role">
          </div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-sm btn-secondary" data-bs-dismiss="modal">Vazgeç</button>
          <button type="button" class="btn btn-sm btn-primary" onclick="submitNewTable()"><i class="bi bi-plus-lg me-1"></i>Oluştur</button>
        </div>
      </div>
    </div>
  </div>

  <!-- New Database Modal -->
  <div class="modal fade" id="newDbModal" tabindex="-1">
    <div class="modal-dialog modal-dialog-centered">
      <div class="modal-content">
        <div class="modal-header">
          <h6 class="modal-title fw-bold"><i class="bi bi-database-add text-warning me-1"></i>Yeni Veritabanı Oluştur</h6>
          <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
        </div>
        <div class="modal-body">
          <label class="form-label small fw-semibold">Veritabanı Adı</label>
          <div class="input-group">
            <input id="new-db-name" type="text" class="form-control mono" placeholder="eticaret">
            <span class="input-group-text mono">.db</span>
          </div>
          <div class="form-text">Sadece harf, rakam, <code>_</code> ve <code>-</code> kullanılabilir.</div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-sm btn-secondary" data-bs-dismiss="modal">Vazgeç</button>
          <button type="button" class="btn btn-sm btn-warning" onclick="submitNewDb()"><i class="bi bi-plus-lg me-1"></i>Oluştur</button>
        </div>
      </div>
    </div>
  </div>

  <!-- Edit Row Modal -->
  <div class="modal fade" id="editRowModal" tabindex="-1">
    <div class="modal-dialog modal-dialog-centered">
      <div class="modal-content">
        <div class="modal-header">
          <h6 class="modal-title fw-bold"><i class="bi bi-pencil-square text-primary me-1"></i>Satırı Düzenle <span class="badge text-bg-secondary mono" id="edit-row-id-badge"></span></h6>
          <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
        </div>
        <div class="modal-body" id="edit-row-fields"></div>
        <div class="modal-footer">
          <button type="button" class="btn btn-sm btn-secondary" data-bs-dismiss="modal">Vazgeç</button>
          <button type="button" class="btn btn-sm btn-primary" onclick="submitEditRow()"><i class="bi bi-check-lg me-1"></i>Güncelle</button>
        </div>
      </div>
    </div>
  </div>

  <!-- Panel Settings Modal -->
  <div class="modal fade" id="settingsModal" tabindex="-1">
    <div class="modal-dialog modal-dialog-centered">
      <div class="modal-content">
        <div class="modal-header">
          <h6 class="modal-title fw-bold d-flex align-items-center gap-2">
            <span><i class="bi bi-gear-fill text-warning me-1"></i>Panel Ayarları</span>
            <span class="badge bg-success-subtle text-success-emphasis border border-success-subtle" style="font-size:.65rem;">.db kalıcı</span>
          </h6>
          <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
        </div>
        <div class="modal-body">
          <div class="row g-2 mb-3">
            <div class="col-6">
              <label class="form-label small fw-semibold">Tema</label>
              <select id="set-theme" class="form-select form-select-sm">
                <option value="dark">Karanlık (Dark)</option>
                <option value="light">Aydınlık (Light)</option>
              </select>
            </div>
            <div class="col-6">
              <label class="form-label small fw-semibold">SQL Editör Fontu</label>
              <select id="set-font-size" class="form-select form-select-sm mono">
                <option value="12">12 px</option>
                <option value="13">13 px</option>
                <option value="14">14 px</option>
                <option value="15">15 px</option>
                <option value="16">16 px</option>
              </select>
            </div>
          </div>
          <div class="row g-2 mb-3">
            <div class="col-6">
              <label class="form-label small fw-semibold">Varsayılan Sayfa Boyutu</label>
              <select id="set-page-size" class="form-select form-select-sm mono">
                <option value="25">25 satır</option>
                <option value="50">50 satır</option>
                <option value="100">100 satır</option>
                <option value="200">200 satır</option>
              </select>
            </div>
            <div class="col-6">
              <label class="form-label small fw-semibold">Canlı Yenileme Aralığı</label>
              <select id="set-refresh-sec" class="form-select form-select-sm mono">
                <option value="3">3 saniye</option>
                <option value="5">5 saniye</option>
                <option value="10">10 saniye</option>
                <option value="30">30 saniye</option>
              </select>
            </div>
          </div>
          <div class="mb-3">
            <label class="form-label small fw-semibold">Varsayılan Batch Chunk Boyutu</label>
            <select id="set-batch-size" class="form-select form-select-sm mono">
              <option value="100">100 komut</option>
              <option value="500">500 komut</option>
              <option value="1000">1.000 komut</option>
              <option value="5000">5.000 komut</option>
            </select>
          </div>
          <div class="form-check form-switch mb-2">
            <input class="form-check-input" type="checkbox" id="set-confirm-delete" checked>
            <label class="form-check-label small" for="set-confirm-delete">Silme işlemlerinden önce onay iste</label>
          </div>
          <div class="form-check form-switch mb-2">
            <input class="form-check-input" type="checkbox" id="set-compact-mode">
            <label class="form-check-label small" for="set-compact-mode">Geniş / ferah tablo satır yüksekliği</label>
          </div>
          <hr class="my-2">
          <div class="d-flex flex-wrap gap-2">
            <button type="button" class="btn btn-sm btn-outline-danger" onclick="clearHistory();showToast(true,'Sorgu geçmişi temizlendi.')"><i class="bi bi-clock-history me-1"></i>Geçmişi Temizle</button>
            <button type="button" class="btn btn-sm btn-outline-warning" onclick="clearPerfSamples();showToast(true,'Performans ölçümleri sıfırlandı.')"><i class="bi bi-speedometer2 me-1"></i>Ölçümleri Sıfırla</button>
          </div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-sm btn-outline-secondary me-auto" onclick="resetSettings()">Varsayılanlar</button>
          <button type="button" class="btn btn-sm btn-secondary" data-bs-dismiss="modal">Kapat</button>
          <button type="button" class="btn btn-sm btn-primary" onclick="saveSettings()"><i class="bi bi-database-check me-1"></i>.db'ye Kaydet</button>
        </div>
      </div>
    </div>
  </div>

  <script src="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/js/bootstrap.bundle.min.js"></script>
  <script>
    let tables = [];
    let selectedTable = null;
    let activeDb = 'luna.db';
    let activeTab = 'browse';
    let lastData = null;
    let statsData = {};
    let browsePage = 0;
    let sortCol = null;
    let sortDir = 'ASC';
    let editRowId = null;
    let autoRefreshTimer = null;
    let newTblModal = null;
    let newDbModal = null;
    let editRowModal = null;
    let historyItems = JSON.parse(localStorage.getItem('luna_sql_history') || '[]');

    const SNIPPETS = [
      ['SELECT', () => `SELECT * FROM ${selectedTable || 't'} LIMIT 50;`],
      ['INSERT', () => `INSERT INTO ${selectedTable || 't'} VALUES ('deger1', 'deger2');`],
      ['JOIN', () => `SELECT * FROM t1 INNER JOIN t2 ON t1.id = t2.user_id;`],
      ['GROUP BY', () => `SELECT role, COUNT(*) FROM ${selectedTable || 't'} GROUP BY role;`],
      ['IS NULL', () => `SELECT * FROM ${selectedTable || 't'} WHERE name IS NOT NULL;`],
      ['BETWEEN', () => `SELECT * FROM ${selectedTable || 't'} WHERE id BETWEEN 1 AND 10;`],
      ['DISTINCT', () => `SELECT DISTINCT role FROM ${selectedTable || 't'};`],
      ['UNION', () => `SELECT name FROM t1 UNION SELECT name FROM t2;`],
      ['WITH CTE', () => `WITH top_rows AS (SELECT * FROM ${selectedTable || 't'} LIMIT 10) SELECT * FROM top_rows;`],
      ['VECTOR', () => `SELECT VECTOR_SEARCH(${selectedTable || 'docs'}, '[0.1, 0.2, 0.3]', 5);`],
      ['FTS', () => `SELECT FULLTEXT_SEARCH(${selectedTable || 'docs'}, 'luna', 5);`],
      ['TIME-TRAVEL', () => `SELECT * FROM ${selectedTable || 't'} AS OF VERSION 1;`],
      ['VERSIONS', () => `SHOW VERSIONS;`],
      ['CHECKPOINT', () => `CHECKPOINT;`],
      ['VERIFY PAGER', () => `VERIFY PAGER;`],
      ['CASE WHEN', () => `SELECT id, CASE WHEN id <= 5 THEN 'early' ELSE 'late' END AS grp FROM ${selectedTable || 't'} LIMIT 20;`],
      ['SCALAR', () => `SELECT UPPER(name) AS uname, LENGTH(name) AS len FROM ${selectedTable || 't'} LIMIT 20;`],
      ['PREPARE', () => `PREPARE find_id AS SELECT * FROM ${selectedTable || 't'} WHERE id = ?;\nEXECUTE find_id(1);`],
      ['CACHE STATS', () => `SHOW CACHE STATS;`],
    ];

    function renderSnippets() {
      document.getElementById('snippet-bar').innerHTML = SNIPPETS.map(([lbl, _], i) =>
        `<span class="badge rounded-pill text-bg-dark border border-secondary snippet-chip px-2 py-1" onclick="insertSnippet(${i})">${lbl}</span>`
      ).join('');
    }
    function insertSnippet(i) {
      document.getElementById('sql-input').value = SNIPPETS[i][1]();
    }

    function showToast(ok, msg) {
      const id = 't' + Date.now() + Math.random().toString(16).slice(2,6);
      const html = `<div id="${id}" class="toast align-items-center text-bg-${ok ? 'success' : 'danger'} border-0" role="alert">
        <div class="d-flex">
          <div class="toast-body small"><i class="bi ${ok ? 'bi-check-circle' : 'bi-exclamation-triangle'} me-2"></i>${esc(msg)}</div>
          <button type="button" class="btn-close btn-close-white me-2 m-auto" data-bs-dismiss="toast"></button>
        </div>
      </div>`;
      const c = document.getElementById('toast-container');
      c.insertAdjacentHTML('beforeend', html);
      const el = document.getElementById(id);
      const t = new bootstrap.Toast(el, { delay: 3200 });
      t.show();
      el.addEventListener('hidden.bs.toast', () => el.remove());
    }

    function initTheme() {
      const saved = localStorage.getItem('luna_theme') || 'dark';
      document.documentElement.setAttribute('data-bs-theme', saved);
      document.getElementById('theme-icon').className = saved === 'dark' ? 'bi bi-sun-fill' : 'bi bi-moon-stars-fill';
    }
    function toggleTheme() {
      const cur = document.documentElement.getAttribute('data-bs-theme') || 'dark';
      const next = cur === 'dark' ? 'light' : 'dark';
      document.documentElement.setAttribute('data-bs-theme', next);
      localStorage.setItem('luna_theme', next);
      document.getElementById('theme-icon').className = next === 'dark' ? 'bi bi-sun-fill' : 'bi bi-moon-stars-fill';
    }
    function toggleAutoRefresh() {
      const on = document.getElementById('auto-refresh-toggle').checked;
      if (autoRefreshTimer) { clearInterval(autoRefreshTimer); autoRefreshTimer = null; }
      if (on) autoRefreshTimer = setInterval(() => { refreshAll(); }, 5000);
    }

    function esc(s) {
      return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
    }
    function setBanner(ok, text, meta) {
      const icon = ok ? 'bi-check-circle-fill' : 'bi-exclamation-triangle-fill';
      document.getElementById('banner').innerHTML =
        `<div class="alert alert-${ok ? 'success' : 'danger'} py-2 px-3 d-flex justify-content-between align-items-center small mb-3">
          <span><i class="bi ${icon} me-2"></i>${esc(text)}</span>
          <span class="badge text-bg-dark mono">${esc(meta || '')}</span>
        </div>`;
    }
    function clearBanner() { document.getElementById('banner').innerHTML = ''; }

    let perfSamples = JSON.parse(localStorage.getItem('luna_perf_samples') || '[]');
    function fmtBytes(b) {
      if (!b || b < 1024) return `${b || 0} B`;
      if (b < 1048576) return `${(b / 1024).toFixed(1)} KB`;
      if (b < 1073741824) return `${(b / 1048576).toFixed(2)} MB`;
      return `${(b / 1073741824).toFixed(2)} GB`;
    }
    function recordPerf(sql, us, core, ok) {
      perfSamples.push({ sql: sql.slice(0, 120), us: Number(us) || 0, core: core || '?', ok: !!ok, ts: Date.now() });
      if (perfSamples.length > 200) perfSamples = perfSamples.slice(-200);
      localStorage.setItem('luna_perf_samples', JSON.stringify(perfSamples));
    }
    const _origFetch = window.fetch.bind(window);
    window.fetch = function(input, init) {
      const url = typeof input === 'string' ? input : (input && input.url) || '';
      const key = sessionStorage.getItem('luna_api_key');
      if (key && url.startsWith('/api/')) {
        const opts = Object.assign({}, init || {});
        const hdrs = new Headers(opts.headers || {});
        if (!hdrs.has('X-API-Key')) hdrs.set('X-API-Key', key);
        opts.headers = hdrs;
        return _origFetch(input, opts);
      }
      return _origFetch(input, init);
    };
    function configureApiKey() {
      const cur = sessionStorage.getItem('luna_api_key') || '';
      const next = prompt('LUNA_API_KEY (temizlemek için boş bırakın):', cur);
      if (next === null) return;
      if (next.trim()) sessionStorage.setItem('luna_api_key', next.trim());
      else sessionStorage.removeItem('luna_api_key');
      showToast(true, next.trim() ? 'API anahtarı oturuma kaydedildi.' : 'API anahtarı temizlendi.');
      refreshAll();
    }

    async function apiQuery(sql) {
      const r = await fetch('/api/query', { method: 'POST', body: sql });
      const d = await r.json();
      recordPerf(sql, d.elapsed_us, d.engine_core, d.ok);
      return d;
    }

    async function loadDatabases() {
      try {
        const r = await fetch('/api/databases');
        const d = await r.json();
        activeDb = d.active || 'luna.db';
        const sel = document.getElementById('db-select');
        if (sel && d.databases) {
          sel.innerHTML = d.databases.map(n => `<option value="${esc(n)}" ${n === activeDb ? 'selected' : ''}>${esc(n)}</option>`).join('');
        }
        document.getElementById('db-name-label').textContent = activeDb;
      } catch (_) {}
    }
    async function switchDatabase(name) {
      if (!name) return;
      const r = await fetch('/api/databases/switch', { method: 'POST', body: name });
      const d = await r.json();
      showToast(d.ok, d.message || name);
      if (d.ok) {
        selectedTable = null;
        browsePage = 0;
        sortCol = null;
        await refreshAll();
      }
    }
    function openNewDbModal() {
      if (!newDbModal) newDbModal = new bootstrap.Modal(document.getElementById('newDbModal'));
      document.getElementById('new-db-name').value = '';
      newDbModal.show();
    }
    async function submitNewDb() {
      const name = document.getElementById('new-db-name').value.trim();
      if (!name) return;
      const r = await fetch('/api/databases/create', { method: 'POST', body: name });
      const d = await r.json();
      newDbModal.hide();
      showToast(d.ok, d.message || (d.ok ? 'Veritabanı oluşturuldu.' : 'Hata oluştu.'));
      if (d.ok) {
        selectedTable = null;
        browsePage = 0;
        sortCol = null;
        await refreshAll();
      }
    }
    async function deleteActiveDatabase() {
      if (!activeDb || activeDb === 'luna.db') {
        showToast(false, 'Varsayılan luna.db silinemez.');
        return;
      }
      if (!confirm(`'${activeDb}' veritabanını kalıcı olarak silmek istiyor musunuz?`)) return;
      const r = await fetch('/api/databases/delete', { method: 'POST', body: activeDb });
      const d = await r.json();
      showToast(d.ok, d.message || '');
      selectedTable = null;
      await refreshAll();
    }

    function renderResultTable(d, withActions = false) {
      if (!d || !d.columns || d.columns.length === 0) {
        return `<div class="p-3 text-body-secondary">${esc(d?.message || 'Kayıt yok.')}</div>`;
      }
      const idIdx = d.columns.findIndex(c => c.toLowerCase() === 'id');
      let h = '<table class="table table-sm table-striped table-hover mb-0 table-sticky mono align-middle"><thead><tr>';
      h += d.columns.map(c => {
        const arrow = (withActions && sortCol === c) ? (sortDir === 'ASC' ? ' ▲' : ' ▼') : '';
        const cls = withActions ? 'sortable-th' : '';
        const attrs = withActions ? `data-action="toggle-sort" data-col="${esc(c)}"` : '';
        return `<th class="${cls}" ${attrs}>${esc(c)}${arrow}</th>`;
      }).join('');
      if (withActions && idIdx >= 0) h += '<th class="text-end" style="width:110px;">İşlem</th>';
      h += '</tr></thead><tbody>';
      if (!d.rows || d.rows.length === 0) {
        h += `<tr><td colspan="${d.columns.length + (withActions ? 1 : 0)}" class="text-body-secondary text-center py-3">0 satır döndü.</td></tr>`;
      } else {
        h += d.rows.map((row, ri) => {
          let rhtml = '<tr>' + row.map(cell => `<td>${esc(cell)}</td>`).join('');
          if (withActions && idIdx >= 0) {
            const rid = row[idIdx];
            rhtml += `<td class="text-end text-nowrap">
              <button class="btn btn-sm btn-outline-primary py-0 px-1 me-1" title="Düzenle" data-action="edit-row" data-idx="${ri}"><i class="bi bi-pencil"></i></button>
              <button class="btn btn-sm btn-outline-danger py-0 px-1" title="Sil" data-action="delete-row" data-id="${esc(rid)}"><i class="bi bi-trash"></i></button>
            </td>`;
          }
          return rhtml + '</tr>';
        }).join('');
      }
      h += '</tbody></table>';
      return h;
    }

    function toggleSort(col) {
      if (sortCol === col) sortDir = sortDir === 'ASC' ? 'DESC' : 'ASC';
      else { sortCol = col; sortDir = 'ASC'; }
      browsePage = 0;
      refreshBrowse();
    }
    function prevPage() { if (browsePage > 0) { browsePage--; refreshBrowse(); } }
    function nextPage() { browsePage++; refreshBrowse(); }

    function openEditRow(rowIdx) {
      if (!lastData || !lastData.rows[rowIdx]) return;
      const cols = lastData.columns;
      const row = lastData.rows[rowIdx];
      const idIdx = cols.findIndex(c => c.toLowerCase() === 'id');
      if (idIdx < 0) return;
      editRowId = row[idIdx];
      document.getElementById('edit-row-id-badge').textContent = `id=${editRowId}`;
      document.getElementById('edit-row-fields').innerHTML = cols.map((c, i) => {
        if (i === idIdx) return '';
        return `<div class="mb-2"><label class="form-label small fw-semibold mb-1">${esc(c)}</label>
          <input type="text" class="form-control form-control-sm mono edit-field" data-col="${esc(c)}" value="${esc(row[i])}"></div>`;
      }).join('');
      if (!editRowModal) editRowModal = new bootstrap.Modal(document.getElementById('editRowModal'));
      editRowModal.show();
    }
    async function submitEditRow() {
      if (!selectedTable || editRowId === null) return;
      const sets = [...document.querySelectorAll('.edit-field')].map(el => `${el.dataset.col} = '${el.value.replace(/'/g, "''")}'`);
      if (!sets.length) return;
      const d = await apiQuery(`UPDATE ${selectedTable} SET ${sets.join(', ')} WHERE id = ${editRowId};`);
      editRowModal.hide();
      showToast(d.ok, d.message);
      await refreshAll();
    }
    async function deleteRow(rid) {
      if (!selectedTable || !confirm(`id=${rid} satırını silmek istiyor musunuz?`)) return;
      const d = await apiQuery(`DELETE FROM ${selectedTable} WHERE id = ${rid};`);
      showToast(d.ok, d.message);
      await refreshAll();
    }

    function updateBreadcrumb() {
      let b = `<i class="bi bi-hdd-network me-1"></i><span>127.0.0.1</span><span class="mx-1">/</span><strong class="text-body">${esc(activeDb)}</strong>`;
      if (selectedTable) b += `<span class="mx-1">/</span><span class="badge bg-primary">${esc(selectedTable)}</span>`;
      document.getElementById('breadcrumb-text').innerHTML = b;
    }

    function switchTab(tab) {
      activeTab = tab;
      document.querySelectorAll('#studio-tabs .nav-link').forEach(el => el.classList.toggle('active', el.dataset.tab === tab));
      document.querySelectorAll('section[id^="pane-"]').forEach(el => el.classList.toggle('d-none', el.id !== 'pane-' + tab));
      clearBanner();
      if (tab === 'browse') refreshBrowse();
      else if (tab === 'structure') loadStructure();
      else if (tab === 'insert') buildInsertForm();
      else if (tab === 'search') buildSearchForm();
      else if (tab === 'sql') { renderSnippets(); renderHistory(); loadSavedQueries(); }
      else if (tab === 'cluster') loadClusterAndPager();
      else if (tab === 'perf') loadPerfTab();
      else if (tab === 'schema') loadSchemaTab();
      else if (tab === 'stream') loadStreamTab();
    }

    let cdcEvents = [];
    let cdcAbort = null;
    let cdcLastId = 0;

    function updateCdcUiState(connected, errText) {
      const badge = document.getElementById('cdc-status-badge');
      const btn = document.getElementById('cdc-toggle-btn');
      if (!badge || !btn) return;
      if (connected) {
        badge.className = 'badge text-bg-success';
        badge.textContent = 'Canlı Bağlı';
        btn.className = 'btn btn-sm btn-outline-danger';
        btn.innerHTML = '<i class="bi bi-stop-fill me-1"></i>Durdur';
      } else {
        badge.className = errText ? 'badge text-bg-danger' : 'badge text-bg-secondary';
        badge.textContent = errText || 'Bağlı Değil';
        btn.className = 'btn btn-sm btn-success';
        btn.innerHTML = '<i class="bi bi-play-fill me-1"></i>Başlat';
      }
    }

    function renderCdcFeed() {
      const tbody = document.getElementById('cdc-feed-body');
      const countBadge = document.getElementById('cdc-count-badge');
      if (!tbody) return;
      const tblFilter = (document.getElementById('cdc-filter-table')?.value || '').trim().toLowerCase();
      const opFilter = (document.getElementById('cdc-filter-op')?.value || '').trim().toUpperCase();
      const filtered = cdcEvents.filter(ev => {
        if (opFilter && ev.op !== opFilter) return false;
        if (tblFilter && !(ev.table || '').toLowerCase().includes(tblFilter)) return false;
        return true;
      });
      if (countBadge) countBadge.textContent = filtered.length + ' olay';
      if (!filtered.length) {
        tbody.innerHTML = '<tr><td colspan="6" class="text-center text-body-secondary py-4 small">Henüz CDC olayı yok. INSERT / UPDATE / DELETE çalıştırıldığında burada canlı görünür.</td></tr>';
        return;
      }
      tbody.innerHTML = filtered.slice(0, 200).map(ev => {
        const opCls = ev.op === 'INSERT' ? 'text-bg-success' : (ev.op === 'UPDATE' ? 'text-bg-warning' : 'text-bg-danger');
        const ts = ev.timestamp_ms ? new Date(ev.timestamp_ms).toLocaleTimeString() : '-';
        return `<tr>
          <td class="font-monospace small text-body-secondary">${esc(String(ev.id))}</td>
          <td class="font-monospace small">${esc(ts)}</td>
          <td><span class="badge ${opCls}">${esc(ev.op)}</span></td>
          <td class="fw-semibold small">${esc(ev.table)}</td>
          <td class="font-monospace small text-break">${esc(ev.sql)}</td>
          <td class="small text-body-secondary">${esc(ev.message || '')}</td>
        </tr>`;
      }).join('');
    }

    function clearCdcFeed() {
      cdcEvents = [];
      renderCdcFeed();
    }

    function stopCdcStream() {
      if (cdcAbort) {
        cdcAbort.abort();
        cdcAbort = null;
      }
      updateCdcUiState(false);
    }

    async function startCdcStream() {
      stopCdcStream();
      cdcAbort = new AbortController();
      updateCdcUiState(true);
      try {
        const url = cdcLastId > 0 ? ('/api/stream?since=' + cdcLastId) : '/api/stream';
        const resp = await fetch(url, {
          headers: { 'Accept': 'text/event-stream' },
          signal: cdcAbort.signal
        });
        if (!resp.ok || !resp.body) {
          updateCdcUiState(false, 'Hata: HTTP ' + resp.status);
          cdcAbort = null;
          return;
        }
        const reader = resp.body.getReader();
        const decoder = new TextDecoder();
        let buf = '';
        while (true) {
          const { value, done } = await reader.read();
          if (done) break;
          buf += decoder.decode(value, { stream: true });
          const frames = buf.split('\n\n');
          buf = frames.pop() || '';
          for (const frame of frames) {
            const dataLine = frame.split('\n').find(l => l.startsWith('data:'));
            if (!dataLine) continue;
            try {
              const ev = JSON.parse(dataLine.slice(5).trim());
              if (ev && typeof ev.id === 'number') {
                if (ev.id > cdcLastId) cdcLastId = ev.id;
                if (!cdcEvents.some(x => x.id === ev.id)) {
                  cdcEvents.unshift(ev);
                  if (cdcEvents.length > 500) cdcEvents.length = 500;
                }
              }
            } catch (_) {}
          }
          renderCdcFeed();
        }
        updateCdcUiState(false);
      } catch (err) {
        if (err && err.name === 'AbortError') {
          updateCdcUiState(false);
        } else {
          updateCdcUiState(false, 'Bağlantı kesildi');
        }
      } finally {
        cdcAbort = null;
      }
    }

    function toggleCdcStream() {
      if (cdcAbort) stopCdcStream();
      else startCdcStream();
    }

    function loadStreamTab() {
      renderCdcFeed();
      if (!cdcAbort) startCdcStream();
    }

    function goHome() {
      selectedTable = null;
      browsePage = 0;
      sortCol = null;
      renderTableTree();
      updateBreadcrumb();
      switchTab('browse');
    }
    function selectTable(name) {
      selectedTable = name;
      browsePage = 0;
      sortCol = null;
      renderTableTree();
      updateBreadcrumb();
      switchTab(activeTab === 'cluster' || activeTab === 'export' || activeTab === 'import' ? 'browse' : activeTab);
    }

    async function loadStats() {
      const r = await fetch('/api/stats');
      statsData = await r.json();
      document.getElementById('stats-grid').innerHTML = `
        <div class="col-6 col-lg"><div class="card stat-card shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">Tablolar</div><div class="fs-4 fw-bold">${statsData.table_count ?? 0}</div></div></div></div>
        <div class="col-6 col-lg"><div class="card stat-card info shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">Toplam Satır</div><div class="fs-4 fw-bold">${statsData.total_rows ?? 0}</div></div></div></div>
        <div class="col-6 col-lg"><div class="card stat-card warn shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">OLTP Sorgu</div><div class="fs-4 fw-bold">${statsData.oltp_queries ?? 0}</div></div></div></div>
        <div class="col-6 col-lg"><div class="card stat-card shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">OLAP Sorgu</div><div class="fs-4 fw-bold">${statsData.olap_queries ?? 0}</div></div></div></div>
        <div class="col-6 col-lg"><div class="card stat-card succ shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">WAL Yazma</div><div class="fs-4 fw-bold">${statsData.wal_writes ?? 0}</div></div></div></div>
      `;
      updateBreadcrumb();
    }

    async function loadTables() {
      const r = await fetch('/api/tables');
      tables = await r.json();
      document.getElementById('db-tbl-count').textContent = tables.length;
      renderTableTree();
    }

    function renderTableTree() {
      const filter = (document.getElementById('tbl-filter').value || '').toLowerCase();
      const el = document.getElementById('table-tree');
      const filtered = tables.filter(t => t.name.toLowerCase().includes(filter));
      if (!filtered.length) {
        el.innerHTML = '<div class="text-body-secondary small text-center py-3">Tablo yok</div>';
        return;
      }
      el.innerHTML = filtered.map(t => `
        <div class="tree-item d-flex align-items-center justify-content-between ${selectedTable === t.name ? 'active' : ''}" data-action="select-table" data-table="${esc(t.name)}">
          <span class="text-truncate"><i class="bi bi-table me-2 opacity-75"></i>${esc(t.name)}</span>
          <span class="badge bg-body-secondary text-body-emphasis">${t.rows}</span>
        </div>
      `).join('');
    }

    async function refreshBrowse() {
      const title = document.getElementById('browse-title');
      const body = document.getElementById('browse-body');
      const dropBtn = document.getElementById('btn-drop-tbl');
      const explainBtn = document.getElementById('btn-explain-tbl');
      const pager = document.getElementById('browse-pager-controls');
      if (!selectedTable) {
        title.innerHTML = '<i class="bi bi-grid-3x3-gap me-1"></i>Veritabanı Tabloları';
        dropBtn.style.display = 'none';
        if (explainBtn) explainBtn.style.display = 'none';
        pager.classList.add('d-none'); pager.classList.remove('d-flex');
        if (!tables.length) {
          body.innerHTML = '<div class="p-3 text-body-secondary">Henüz tablo yok. Soldan <strong>Yeni Tablo</strong> butonuyla başlayabilirsiniz.</div>';
          return;
        }
        let h = '<table class="table table-sm table-striped table-hover mb-0 align-middle"><thead><tr><th>Tablo</th><th>Kolonlar</th><th>Satır</th><th class="text-end">İşlemler</th></tr></thead><tbody>';
        h += tables.map(t => `<tr>
          <td class="fw-semibold"><i class="bi bi-table text-primary me-2"></i>${esc(t.name)}</td>
          <td class="mono small text-body-secondary">${esc((t.columns || []).join(', '))}</td>
          <td><span class="badge text-bg-secondary">${t.rows}</span></td>
          <td class="text-end">
            <div class="btn-group btn-group-sm">
              <button class="btn btn-outline-primary" data-action="select-table" data-table="${esc(t.name)}">Gözat</button>
              <button class="btn btn-outline-secondary" data-action="struct-table" data-table="${esc(t.name)}">Yapı</button>
              <button class="btn btn-outline-success" data-action="insert-table" data-table="${esc(t.name)}">Ekle</button>
            </div>
          </td>
        </tr>`).join('');
        h += '</tbody></table>';
        body.innerHTML = h;
      } else {
        title.innerHTML = `<i class="bi bi-table me-1"></i>Gözat: <span class="text-primary">${esc(selectedTable)}</span>`;
        dropBtn.style.display = 'inline-block';
        if (explainBtn) explainBtn.style.display = 'inline-block';
        pager.classList.remove('d-none'); pager.classList.add('d-flex');
        const limit = parseInt(document.getElementById('page-size').value || '50', 10);
        const offset = browsePage * limit;
        const orderClause = sortCol ? ` ORDER BY ${sortCol} ${sortDir}` : '';
        document.getElementById('page-indicator').textContent = `${browsePage + 1}`;
        const d = await apiQuery(`SELECT * FROM ${selectedTable}${orderClause} LIMIT ${limit} OFFSET ${offset};`);
        lastData = d;
        setBanner(d.ok, d.message, `${d.engine_core} • ${d.elapsed_us} µs`);
        body.innerHTML = renderResultTable(d, true);
      }
    }

    function loadStructure() {
      const body = document.getElementById('struct-body');
      const title = document.getElementById('struct-title');
      if (!selectedTable) {
        title.innerHTML = '<i class="bi bi-diagram-2 me-1"></i>Tablo Yapısı';
        body.innerHTML = '<div class="p-3 text-body-secondary">Soldan bir tablo seçin.</div>';
        return;
      }
      title.innerHTML = `<i class="bi bi-diagram-2 me-1"></i>Yapı: <span class="text-primary">${esc(selectedTable)}</span>`;
      const tbl = tables.find(t => t.name === selectedTable);
      if (!tbl) return;
      let h = '<table class="table table-sm table-striped table-hover mb-0 align-middle mono"><thead><tr><th>#</th><th>Kolon</th><th class="text-end">İşlem</th></tr></thead><tbody>';
      h += `<tr><td>0</td><td class="fw-bold"><i class="bi bi-key-fill text-warning me-1"></i>id <span class="badge text-bg-warning">PK</span></td><td class="text-end text-body-secondary small">sabit</td></tr>`;
      h += (tbl.columns || []).map((c, i) => `<tr>
        <td>${i + 1}</td>
        <td class="fw-semibold">${esc(c)}</td>
        <td class="text-end text-nowrap">
          <button class="btn btn-sm btn-outline-warning py-0 me-1" data-action="rename-col" data-col="${esc(c)}"><i class="bi bi-pencil me-1"></i>Yeniden Adlandır</button>
          <button class="btn btn-sm btn-outline-danger py-0" data-action="drop-col" data-col="${esc(c)}"><i class="bi bi-trash me-1"></i>Sil</button>
        </td>
      </tr>`).join('');
      h += '</tbody></table>';
      body.innerHTML = h;
    }

    async function addColumn() {
      if (!selectedTable) return;
      const col = document.getElementById('alter-col-name').value.trim();
      if (!col) return;
      const d = await apiQuery(`ALTER TABLE ${selectedTable} ADD COLUMN ${col};`);
      showToast(d.ok, d.message);
      document.getElementById('alter-col-name').value = '';
      await refreshAll();
      loadStructure();
    }
    async function renameColumn(oldCol) {
      if (!selectedTable) return;
      const newCol = prompt(`'${oldCol}' kolonunun yeni adı:`, oldCol);
      if (!newCol || newCol.trim() === oldCol) return;
      const d = await apiQuery(`ALTER TABLE ${selectedTable} RENAME COLUMN ${oldCol} TO ${newCol.trim()};`);
      showToast(d.ok, d.message);
      await refreshAll();
      loadStructure();
    }
    async function dropColumn(col) {
      if (!selectedTable || !confirm(`'${col}' kolonunu silmek istiyor musunuz?`)) return;
      const d = await apiQuery(`ALTER TABLE ${selectedTable} DROP COLUMN ${col};`);
      showToast(d.ok, d.message);
      await refreshAll();
      loadStructure();
    }
    async function createIndex() {
      if (!selectedTable) return;
      const col = document.getElementById('idx-col-name').value.trim();
      const idxType = document.getElementById('idx-type').value;
      if (!col) return;
      const d = await apiQuery(`CREATE ${idxType} idx_${selectedTable}_${col} ON ${selectedTable} (${col});`);
      showToast(d.ok, d.message);
      document.getElementById('idx-col-name').value = '';
    }
    async function dropSelectedTable() {
      if (!selectedTable || !confirm(`'${selectedTable}' tablosunu kalıcı olarak silmek istiyor musunuz?`)) return;
      const d = await apiQuery(`DROP TABLE ${selectedTable};`);
      showToast(d.ok, d.message);
      selectedTable = null;
      await refreshAll();
      refreshBrowse();
    }

    function openNewTableModal() {
      if (!newTblModal) newTblModal = new bootstrap.Modal(document.getElementById('newTableModal'));
      document.getElementById('new-tbl-name').value = '';
      newTblModal.show();
    }
    async function submitNewTable() {
      const name = document.getElementById('new-tbl-name').value.trim();
      const cols = document.getElementById('new-tbl-cols').value.trim();
      if (!name || !cols) return;
      const d = await apiQuery(`CREATE TABLE ${name} (${cols});`);
      newTblModal.hide();
      showToast(d.ok, d.message);
      await refreshAll();
      if (d.ok) selectTable(name);
    }

    function saveHistory(sql) {
      historyItems = [sql, ...historyItems.filter(x => x !== sql)].slice(0, 25);
      localStorage.setItem('luna_sql_history', JSON.stringify(historyItems));
      renderHistory();
    }
    function renderHistory() {
      const el = document.getElementById('sql-history');
      if (!historyItems.length) { el.innerHTML = '<div class="p-3 text-body-secondary small">Geçmiş boş.</div>'; return; }
      el.innerHTML = historyItems.map((s, i) => `<div class="list-group-item history-item mono small py-2 d-flex justify-content-between align-items-center" data-action="load-history" data-idx="${i}">
        <span class="text-truncate me-2">${esc(s)}</span>
        <i class="bi bi-arrow-return-left text-body-secondary"></i>
      </div>`).join('');
    }
    function clearHistory() {
      historyItems = [];
      localStorage.removeItem('luna_sql_history');
      renderHistory();
    }

    async function runSqlEditor() {
      const raw = document.getElementById('sql-input').value.trim();
      if (!raw) return;
      const d = await apiQuery(raw);
      lastData = d;
      saveHistory(raw);
      setBanner(d.ok, d.message, `${d.engine_core} • ${d.elapsed_us} µs`);
      document.getElementById('sql-latency').textContent = `${d.engine_core} • ${d.elapsed_us} µs`;
      document.getElementById('sql-result').innerHTML = renderResultTable(d, false);
      await loadStats();
      await loadTables();
    }
    async function explainSqlEditor() {
      const sql = document.getElementById('sql-input').value.trim();
      if (!sql) return;
      const d = await apiQuery(sql.toUpperCase().startsWith('EXPLAIN') ? sql : `EXPLAIN ${sql}`);
      setBanner(d.ok, d.message, `${d.engine_core} • ${d.elapsed_us} µs`);
      document.getElementById('sql-result').innerHTML = renderResultTable(d, false);
    }
    document.getElementById('sql-input').addEventListener('keydown', e => {
      if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') { e.preventDefault(); runSqlEditor(); }
    });

    function buildInsertForm() {
      const title = document.getElementById('insert-title');
      const body = document.getElementById('insert-body');
      if (!selectedTable) {
        title.innerHTML = '<i class="bi bi-plus-square me-1"></i>Kayıt Ekle';
        body.innerHTML = '<span class="text-body-secondary">Soldan bir tablo seçin.</span>';
        return;
      }
      const tbl = tables.find(t => t.name === selectedTable);
      if (!tbl) return;
      title.innerHTML = `<i class="bi bi-plus-square me-1"></i>Kayıt Ekle: <span class="text-primary">${esc(selectedTable)}</span>`;
      let h = '<div class="row g-2">';
      h += (tbl.columns || []).map(c => `<div class="col-md-6"><label class="form-label small fw-semibold mb-1">${esc(c)}</label><input type="text" data-col="${esc(c)}" class="form-control form-control-sm mono ins-field" placeholder="${esc(c)}"></div>`).join('');
      h += '</div><button class="btn btn-sm btn-primary mt-3" onclick="submitInsert()"><i class="bi bi-check-lg me-1"></i>Kaydet</button>';
      body.innerHTML = h;
    }
    async function submitInsert() {
      if (!selectedTable) return;
      const vals = [...document.querySelectorAll('.ins-field')].map(el => `'${el.value.replace(/'/g, "''")}'`);
      const d = await apiQuery(`INSERT INTO ${selectedTable} VALUES (${vals.join(', ')});`);
      showToast(d.ok, d.message);
      if (d.ok) {
        document.querySelectorAll('.ins-field').forEach(el => el.value = '');
        await refreshAll();
      }
    }

    function buildSearchForm() {
      const form = document.getElementById('search-form');
      const title = document.getElementById('search-title');
      if (!selectedTable) {
        title.innerHTML = '<i class="bi bi-funnel me-1"></i>Tabloda Ara';
        form.innerHTML = '<div class="col text-body-secondary">Soldan bir tablo seçin.</div>';
        return;
      }
      const tbl = tables.find(t => t.name === selectedTable);
      if (!tbl) return;
      title.innerHTML = `<i class="bi bi-funnel me-1"></i>Ara: <span class="text-primary">${esc(selectedTable)}</span>`;
      form.innerHTML = `
        <div class="col-md-3"><label class="form-label small fw-semibold mb-1">Kolon</label>
          <select id="srch-col" class="form-select form-select-sm mono"><option value="id">id</option>${(tbl.columns || []).map(c => `<option value="${esc(c)}">${esc(c)}</option>`).join('')}</select></div>
        <div class="col-md-3"><label class="form-label small fw-semibold mb-1">Operatör</label>
          <select id="srch-op" class="form-select form-select-sm mono">
            <option value="=">=</option><option value="!=">!=</option>
            <option value="LIKE">LIKE</option><option value=">">&gt;</option><option value="<">&lt;</option>
            <option value="IS NULL">IS NULL</option><option value="IS NOT NULL">IS NOT NULL</option>
          </select></div>
        <div class="col-md-6"><label class="form-label small fw-semibold mb-1">Değer</label>
          <input id="srch-val" type="text" class="form-control form-control-sm mono" placeholder="%aranan%"></div>
      `;
    }
    async function runSearch() {
      if (!selectedTable) return;
      const col = document.getElementById('srch-col').value;
      const op = document.getElementById('srch-op').value;
      const val = document.getElementById('srch-val').value;
      const sql = (op === 'IS NULL' || op === 'IS NOT NULL')
        ? `SELECT * FROM ${selectedTable} WHERE ${col} ${op};`
        : `SELECT * FROM ${selectedTable} WHERE ${col} ${op} '${val.replace(/'/g, "''")}';`;
      const d = await apiQuery(sql);
      lastData = d;
      setBanner(d.ok, d.message, `${d.engine_core} • ${d.elapsed_us} µs`);
      document.getElementById('search-result').innerHTML = renderResultTable(d, true);
    }
    function resetSearch() {
      const v = document.getElementById('srch-val');
      if (v) v.value = '';
      document.getElementById('search-result').innerHTML = '<div class="p-3 text-body-secondary">Temizlendi.</div>';
    }

    function loadImportFile(input) {
      const file = input.files && input.files[0];
      if (!file) return;
      const reader = new FileReader();
      reader.onload = e => { document.getElementById('import-sql').value = e.target.result || ''; };
      reader.readAsText(file);
    }
    function splitSqlStatements(sql) {
      const out = [];
      let cur = '', inSq = false, inDq = false;
      for (let i = 0; i < sql.length; i++) {
        const ch = sql[i];
        if (ch === "'" && !inDq) {
          cur += ch;
          if (inSq && sql[i + 1] === "'") { cur += sql[++i]; }
          else inSq = !inSq;
        } else if (ch === '"' && !inSq) {
          inDq = !inDq;
          cur += ch;
        } else if (ch === ';' && !inSq && !inDq) {
          const t = cur.trim();
          if (t) out.push(t + ';');
          cur = '';
        } else {
          cur += ch;
        }
      }
      if (cur.trim()) out.push(cur.trim() + ';');
      return out;
    }
    async function runImport() {
      const sql = document.getElementById('import-sql').value.trim();
      if (!sql) return;
      const stmts = splitSqlStatements(sql);
      const chunkSize = parseInt(document.getElementById('batch-chunk-size').value || '500', 10);
      const wrap = document.getElementById('batch-progress-wrap');
      const bar = document.getElementById('batch-progress-bar');
      const status = document.getElementById('batch-status');
      const badge = document.getElementById('batch-speed-badge');
      wrap.classList.remove('d-none');
      const t0 = performance.now();
      let done = 0, failed = 0;
      for (let i = 0; i < stmts.length; i += chunkSize) {
        const chunk = stmts.slice(i, i + chunkSize).join('\n');
        const r = await fetch('/api/batch', { method: 'POST', body: chunk });
        const d = await r.json();
        done += Math.min(chunkSize, stmts.length - i);
        if (!d.ok) failed++;
        const pct = Math.round((done / stmts.length) * 100);
        const sec = Math.max((performance.now() - t0) / 1000, 0.001);
        const rps = Math.round(done / sec);
        bar.style.width = `${pct}%`;
        bar.textContent = `${pct}%`;
        status.textContent = `${done}/${stmts.length} komut • ${sec.toFixed(2)}s`;
        badge.textContent = `${rps.toLocaleString()} ops/s`;
      }
      showToast(failed === 0, `Batch tamamlandı: ${stmts.length} komut (${failed} hatalı batch).`);
      await refreshAll();
    }

    function sanitizeSqlIdent(name, fallback, prefix) {
      let s = String(name === null || name === undefined ? '' : name)
        .trim()
        .replace(/[^a-zA-Z0-9_]+/g, '_')
        .replace(/^_+|_+$/g, '')
        .toLowerCase();
      if (!s) s = fallback || 'col';
      if (/^[0-9]/.test(s)) s = (prefix || 'c_') + s;
      return s;
    }

    function dedupeSqlIdents(rawNames) {
      const seen = Object.create(null);
      return rawNames.map((raw, idx) => {
        const base = sanitizeSqlIdent(raw, `col_${idx + 1}`, 'c_');
        if (!seen[base]) {
          seen[base] = 1;
          return base;
        }
        let n = seen[base] + 1;
        while (seen[`${base}_${n}`]) n++;
        seen[base] = n;
        const unique = `${base}_${n}`;
        seen[unique] = 1;
        return unique;
      });
    }

    function sqlLiteral(val) {
      if (val === null || val === undefined) return 'NULL';
      if (typeof val === 'number') return Number.isFinite(val) ? String(val) : 'NULL';
      if (typeof val === 'boolean') return val ? '1' : '0';
      const str = typeof val === 'object' ? JSON.stringify(val) : String(val);
      return "'" + str.replace(/'/g, "''") + "'";
    }

    function parseCsvText(text) {
      const rows = [];
      let row = [];
      let field = '';
      let inQuotes = false;
      for (let i = 0; i < text.length; i++) {
        const ch = text[i];
        if (inQuotes) {
          if (ch === '"') {
            if (text[i + 1] === '"') { field += '"'; i++; }
            else inQuotes = false;
          } else {
            field += ch;
          }
        } else if (ch === '"') {
          inQuotes = true;
        } else if (ch === ',') {
          row.push(field);
          field = '';
        } else if (ch === '\r' || ch === '\n') {
          if (ch === '\r' && text[i + 1] === '\n') i++;
          row.push(field);
          field = '';
          if (row.some(cell => cell.trim() !== '')) rows.push(row);
          row = [];
        } else {
          field += ch;
        }
      }
      if (field.length > 0 || row.length > 0) {
        row.push(field);
        if (row.some(cell => cell.trim() !== '')) rows.push(row);
      }
      return rows;
    }

    function parseWizardData() {
      const raw = (document.getElementById('wizard-input').value || '').trim();
      if (!raw) throw new Error('Lütfen CSV veya JSON verisi girin.');
      const fmtSel = document.getElementById('wizard-format').value || 'auto';
      const format = fmtSel === 'auto' ? (raw.startsWith('[') ? 'json' : 'csv') : fmtSel;
      const tableInput = document.getElementById('wizard-table').value || 'imported_data';
      const tableName = sanitizeSqlIdent(tableInput, 'imported_data', 't_');

      if (format === 'json') {
        const parsed = JSON.parse(raw);
        if (!Array.isArray(parsed) || parsed.length === 0) {
          throw new Error('JSON verisi boş olmayan bir dizi (array) olmalıdır.');
        }
        const rawKeys = [];
        const keySet = new Set();
        for (const item of parsed) {
          if (item && typeof item === 'object' && !Array.isArray(item)) {
            for (const k of Object.keys(item)) {
              if (!keySet.has(k)) { keySet.add(k); rawKeys.push(k); }
            }
          }
        }
        if (!rawKeys.length) throw new Error('JSON dizisi nesne (object) öğeleri içermelidir.');
        const columns = dedupeSqlIdents(rawKeys);
        const rows = parsed
          .filter(item => item && typeof item === 'object' && !Array.isArray(item))
          .map(item => rawKeys.map(k => (Object.prototype.hasOwnProperty.call(item, k) ? item[k] : null)));
        return { format: 'json', tableName, columns, rows };
      }

      const matrix = parseCsvText(raw);
      if (matrix.length < 2) {
        throw new Error('CSV en az 1 başlık satırı ve 1 veri satırı içermelidir.');
      }
      const columns = dedupeSqlIdents(matrix[0]);
      const rows = matrix.slice(1).map(r => columns.map((_, idx) => (idx < r.length ? r[idx] : null)));
      return { format: 'csv', tableName, columns, rows };
    }

    function loadWizardFile(input) {
      const file = input.files && input.files[0];
      if (!file) return;
      const baseName = file.name.replace(/\.[^.]+$/, '');
      const tblEl = document.getElementById('wizard-table');
      if (baseName) tblEl.value = sanitizeSqlIdent(baseName, 'imported_data', 't_');
      const fmtEl = document.getElementById('wizard-format');
      if (/\.json$/i.test(file.name)) fmtEl.value = 'json';
      else if (/\.csv$/i.test(file.name)) fmtEl.value = 'csv';
      const reader = new FileReader();
      reader.onload = e => {
        document.getElementById('wizard-input').value = e.target.result || '';
        previewImportWizard();
      };
      reader.readAsText(file);
    }

    function previewImportWizard() {
      const status = document.getElementById('wizard-status');
      const badge = document.getElementById('wizard-summary-badge');
      const wrap = document.getElementById('wizard-preview-wrap');
      const info = document.getElementById('wizard-cols-info');
      const table = document.getElementById('wizard-preview-table');
      try {
        const parsed = parseWizardData();
        const previewRows = parsed.rows.slice(0, 5);
        badge.textContent = `${parsed.format.toUpperCase()} • ${parsed.rows.length} satır • ${parsed.columns.length} sütun`;
        status.textContent = `Tablo: ${parsed.tableName}`;
        info.innerHTML = `Hedef tablo: <code class="fw-semibold">${esc(parsed.tableName)}</code> • Sütunlar: ${parsed.columns.map(c => `<span class="badge text-bg-secondary me-1">${esc(c)}</span>`).join('')} • İlk ${previewRows.length} / ${parsed.rows.length} satır`;
        const thead = `<thead><tr>${parsed.columns.map(c => `<th>${esc(c)}</th>`).join('')}</tr></thead>`;
        const tbody = `<tbody>${previewRows.map(r => `<tr>${r.map(v => `<td>${v === null || v === undefined ? '<span class="text-body-secondary">NULL</span>' : esc(typeof v === 'object' ? JSON.stringify(v) : String(v))}</td>`).join('')}</tr>`).join('')}</tbody>`;
        table.innerHTML = thead + tbody;
        wrap.classList.remove('d-none');
        return parsed;
      } catch (err) {
        wrap.classList.add('d-none');
        badge.textContent = 'hata';
        status.textContent = err.message || String(err);
        showToast(false, err.message || 'Veri ayrıştırılamadı.');
        return null;
      }
    }

    function clearImportWizard() {
      document.getElementById('wizard-file').value = '';
      document.getElementById('wizard-input').value = '';
      document.getElementById('wizard-table').value = 'imported_data';
      document.getElementById('wizard-format').value = 'auto';
      document.getElementById('wizard-preview-wrap').classList.add('d-none');
      document.getElementById('wizard-preview-table').innerHTML = '';
      document.getElementById('wizard-status').textContent = '';
      document.getElementById('wizard-summary-badge').textContent = 'hazır';
    }

    async function runImportWizard() {
      const parsed = previewImportWizard();
      if (!parsed) return;
      const status = document.getElementById('wizard-status');
      const badge = document.getElementById('wizard-summary-badge');
      const chunkSize = parseInt(document.getElementById('batch-chunk-size').value || '500', 10);
      const colList = parsed.columns.join(', ');
      const stmts = [`CREATE TABLE ${parsed.tableName} (${colList});`];
      for (const row of parsed.rows) {
        const vals = row.map(sqlLiteral).join(', ');
        stmts.push(`INSERT INTO ${parsed.tableName} (${colList}) VALUES (${vals});`);
      }
      const t0 = performance.now();
      let done = 0, failed = 0;
      for (let i = 0; i < stmts.length; i += chunkSize) {
        const chunk = stmts.slice(i, i + chunkSize).join('\n');
        const r = await fetch('/api/batch', { method: 'POST', body: chunk });
        const d = await r.json();
        done += Math.min(chunkSize, stmts.length - i);
        if (!d.ok) failed++;
        const sec = Math.max((performance.now() - t0) / 1000, 0.001);
        status.textContent = `${done}/${stmts.length} komut • ${sec.toFixed(2)}s`;
      }
      badge.textContent = failed === 0 ? `tamamlandı (${parsed.rows.length} satır)` : `hata (${failed} batch)`;
      showToast(failed === 0, `${parsed.tableName} tablosuna ${parsed.rows.length} satır aktarıldı (${failed} hatalı batch).`);
      await refreshAll();
      if (failed === 0) selectTable(parsed.tableName);
    }

    async function explainSelectedTable() {
      if (!selectedTable) return;
      const orderClause = sortCol ? ` ORDER BY ${sortCol} ${sortDir}` : '';
      const q = `EXPLAIN SELECT * FROM ${selectedTable}${orderClause} LIMIT 50;`;
      document.getElementById('sql-input').value = q;
      switchTab('sql');
      await explainSqlEditor();
    }

    function percentile(sorted, p) {
      if (!sorted.length) return 0;
      const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
      return sorted[idx];
    }
    function renderPerfPanel() {
      document.getElementById('perf-count').textContent = perfSamples.length;
      if (!perfSamples.length) {
        document.getElementById('perf-p50').textContent = '-';
        document.getElementById('perf-p95').textContent = '-';
        document.getElementById('perf-p99').textContent = '-';
        document.getElementById('perf-sparkline').innerHTML = 'Henüz sorgu ölçümü yok.';
        document.getElementById('perf-slow-body').innerHTML = '<div class="p-3 text-body-secondary small">Kayıt yok.</div>';
        return;
      }
      const sorted = perfSamples.map(s => s.us).sort((a, b) => a - b);
      const fmt = us => us >= 1000 ? `${(us / 1000).toFixed(2)} ms` : `${us} µs`;
      document.getElementById('perf-p50').textContent = fmt(percentile(sorted, 50));
      document.getElementById('perf-p95').textContent = fmt(percentile(sorted, 95));
      document.getElementById('perf-p99').textContent = fmt(percentile(sorted, 99));

      const recent = perfSamples.slice(-60);
      const maxUs = Math.max(...recent.map(s => s.us), 1);
      const w = 720, h = 110;
      const pts = recent.map((s, i) => {
        const x = recent.length === 1 ? w / 2 : (i / (recent.length - 1)) * w;
        const y = h - Math.max(4, (s.us / maxUs) * (h - 10));
        return `${x.toFixed(1)},${y.toFixed(1)}`;
      }).join(' ');
      document.getElementById('perf-sparkline').innerHTML = `
        <svg viewBox="0 0 ${w} ${h}" class="w-100" style="height:110px;">
          <polyline fill="none" stroke="rgb(13,110,253)" stroke-width="2.5" points="${pts}" />
        </svg>
        <div class="d-flex justify-content-between small text-body-secondary"><span>Son ${recent.length} sorgu</span><span>Maks: ${fmt(maxUs)}</span></div>`;

      const slowest = [...perfSamples].sort((a, b) => b.us - a.us).slice(0, 8);
      document.getElementById('perf-slow-body').innerHTML = '<table class="table table-sm table-striped mb-0 mono small"><thead><tr><th>Sorgu</th><th>Çekirdek</th><th class="text-end">Süre</th></tr></thead><tbody>'
        + slowest.map(s => `<tr><td class="text-truncate" style="max-width:260px;">${esc(s.sql)}</td><td><span class="badge text-bg-secondary">${esc(s.core)}</span></td><td class="text-end fw-semibold text-warning">${fmt(s.us)}</td></tr>`).join('')
        + '</tbody></table>';
    }
    async function loadPerfTab() {
      renderPerfPanel();
      try {
        const r = await fetch('/api/perf');
        const p = await r.json();
        document.getElementById('perf-storage-body').innerHTML = `
          <div class="d-flex justify-content-between border-bottom py-2"><span class="text-body-secondary">Veritabanı Dosyası</span><strong class="mono">${fmtBytes(p.db_bytes)}</strong></div>
          <div class="d-flex justify-content-between border-bottom py-2"><span class="text-body-secondary">4 KB Pager (.pages)</span><strong class="mono">${fmtBytes(p.pages_bytes)}</strong></div>
          <div class="d-flex justify-content-between border-bottom py-2"><span class="text-body-secondary">WAL (.wal)</span><strong class="mono">${fmtBytes(p.wal_bytes)}</strong></div>
          <div class="d-flex justify-content-between border-bottom py-2"><span class="text-body-secondary">Toplam Satır</span><strong class="mono">${(p.total_rows || 0).toLocaleString()}</strong></div>
          <div class="d-flex justify-content-between py-2"><span class="text-body-secondary">Tahmini Bellek</span><strong class="mono text-info">${fmtBytes(p.est_mem_bytes)}</strong></div>`;
      } catch (_) {}
      try {
        const cr = await fetch('/api/query', { method: 'POST', body: 'SHOW CACHE STATS;' });
        const cd = await cr.json();
        document.getElementById('perf-cache-body').innerHTML = renderResultTable(cd, false);
      } catch (_) {}
    }
    async function clearQueryCache() {
      const d = await apiQuery('CLEAR CACHE;');
      showToast(d.ok, d.message);
      loadPerfTab();
    }
    function clearPerfSamples() {
      perfSamples = [];
      localStorage.removeItem('luna_perf_samples');
      renderPerfPanel();
    }
    async function runMiniBenchmark() {
      const box = document.getElementById('bench-result');
      box.innerHTML = '<span class="text-warning"><i class="bi bi-hourglass-split me-1"></i>Mini benchmark çalışıyor...</span>';
      const t0 = performance.now();
      const target = selectedTable || (tables[0] && tables[0].name);
      if (!target) {
        box.innerHTML = '<span class="text-danger">Önce bir tablo oluşturun.</span>';
        return;
      }
      const cRes = await apiQuery(`SELECT COUNT(*) FROM ${target};`);
      const reads = 50;
      let engineUs = Number(cRes.elapsed_us || 0);
      for (let i = 0; i < reads; i++) {
        const r = await apiQuery(`SELECT * FROM ${target} LIMIT 10;`);
        engineUs += Number(r.elapsed_us || 0);
      }
      const totalMs = (performance.now() - t0);
      const engineMs = engineUs / 1000.0;
      const netMs = Math.max(0, totalMs - engineMs);
      box.innerHTML = `<div class="alert alert-success py-2 px-3 mb-0 mono">Benchmark bitti (${esc(target)}): 1 COUNT(*) + ${reads} okuma | <strong>Motor: ${engineMs.toFixed(2)} ms (${engineUs} µs)</strong> • Ağ RTT: ${netMs.toFixed(1)} ms • Toplam: ${totalMs.toFixed(1)} ms (COUNT: ${cRes.elapsed_us} µs)</div>`;
      loadPerfTab();
    }

    let savedQueriesCache = [];
    async function loadSavedQueries() {
      const el = document.getElementById('saved-queries-list');
      if (!el) return;
      try {
        const r = await fetch('/api/saved-queries');
        const d = await r.json();
        savedQueriesCache = (d && d.queries) ? d.queries : [];
        if (!savedQueriesCache.length) {
          el.innerHTML = '<div class="p-3 text-body-secondary small">Henüz kayıtlı sorgu yok.</div>';
          return;
        }
        el.innerHTML = savedQueriesCache.map((q, i) => `
          <div class="list-group-item history-item py-2 d-flex justify-content-between align-items-center gap-2">
            <div class="text-truncate flex-fill" data-action="load-saved-query" data-idx="${i}">
              <strong class="small text-info">${esc(q.name)}</strong>
              <div class="mono small text-body-secondary text-truncate">${esc(q.sql)}</div>
            </div>
            <button class="btn btn-sm btn-outline-danger py-0 px-1" data-action="delete-saved-query" data-idx="${i}" title="Sil"><i class="bi bi-trash"></i></button>
          </div>`).join('');
      } catch (_) {}
    }
    async function saveCurrentQuery() {
      const sql = document.getElementById('sql-input').value.trim();
      if (!sql) { showToast(false, 'Kaydetmek için önce SQL yazın.'); return; }
      const name = prompt('Kayıtlı sorgu adı:');
      if (!name || !name.trim()) return;
      const r = await fetch('/api/saved-queries', { method: 'POST', body: `${name.trim()}\n${sql}` });
      const d = await r.json();
      showToast(d.ok, d.message || 'Kaydedildi.');
      await loadSavedQueries();
    }
    async function deleteSavedQuery(idx) {
      const q = savedQueriesCache[idx];
      if (!q) return;
      const r = await fetch('/api/saved-queries/delete', { method: 'POST', body: q.name });
      const d = await r.json();
      showToast(d.ok, d.message || 'Silindi.');
      await loadSavedQueries();
    }

    async function loadSchemaTab() {
      try {
        const r = await fetch('/api/schema');
        const s = await r.json();
        renderErDiagram(s.tables || []);
        const idxBody = document.getElementById('schema-indexes-body');
        const idxs = s.indexes || [];
        if (!idxs.length) {
          idxBody.innerHTML = '<div class="p-3 text-body-secondary small">Henüz indeks yok.</div>';
        } else {
          idxBody.innerHTML = '<table class="table table-sm table-striped mb-0 mono small"><thead><tr><th>İndeks</th><th>Tür</th><th>Tablo</th><th>Kolon</th></tr></thead><tbody>'
            + idxs.map(ix => `<tr><td>${esc(ix.name)}</td><td><span class="badge text-bg-info">${esc(ix.kind)}</span></td><td>${esc(ix.table)}</td><td>${esc(ix.column)}</td></tr>`).join('')
            + '</tbody></table>';
        }
        const viewBody = document.getElementById('schema-views-body');
        const views = s.views || [];
        if (!views.length) {
          viewBody.innerHTML = '<div class="p-3 text-body-secondary small">Henüz görünüm (VIEW) yok.</div>';
        } else {
          viewBody.innerHTML = '<table class="table table-sm table-striped mb-0 mono small"><thead><tr><th>Görünüm</th><th>SQL</th></tr></thead><tbody>'
            + views.map(v => `<tr><td class="fw-semibold">${esc(v.name)}</td><td class="text-truncate" style="max-width:300px;">${esc(v.sql)}</td></tr>`).join('')
            + '</tbody></table>';
        }
      } catch (_) {}
    }

    function renderErDiagram(tbls) {
      const wrap = document.getElementById('er-diagram-wrap');
      const visible = tbls.filter(t => !t.name.startsWith('_luna_'));
      if (!visible.length) {
        wrap.innerHTML = '<div class="text-body-secondary small">Diyagram için en az bir tablo oluşturun.</div>';
        return;
      }
      const colsPerRow = 3;
      const boxW = 220, gapX = 70, gapY = 48;
      const pos = {};
      let maxW = 0, maxH = 0;
      const rowHeights = [];
      visible.forEach((t, i) => {
        const r = Math.floor(i / colsPerRow);
        const h = 38 + ((t.columns.length + 1) * 20) + 12;
        rowHeights[r] = Math.max(rowHeights[r] || 0, h);
      });
      const rowY = [];
      let curY = 20;
      for (let r = 0; r < rowHeights.length; r++) {
        rowY[r] = curY;
        curY += rowHeights[r] + gapY;
      }
      maxH = Math.max(curY, 180);
      visible.forEach((t, i) => {
        const r = Math.floor(i / colsPerRow);
        const c = i % colsPerRow;
        const x = 20 + c * (boxW + gapX);
        const y = rowY[r];
        const h = 38 + ((t.columns.length + 1) * 20) + 12;
        pos[t.name] = { x, y, w: boxW, h };
        maxW = Math.max(maxW, x + boxW + 30);
      });

      let edgesSvg = '';
      for (const t of visible) {
        const from = pos[t.name];
        for (const fk of (t.foreign_keys || [])) {
          const to = pos[fk.ref_table];
          if (!from || !to) continue;
          const x1 = from.x + from.w;
          const y1 = from.y + 30;
          const x2 = to.x;
          const y2 = to.y + 30;
          const mx = (x1 + x2) / 2;
          edgesSvg += `<path d="M ${x1} ${y1} C ${mx} ${y1}, ${mx} ${y2}, ${x2} ${y2}" fill="none" stroke="rgb(245,158,11)" stroke-width="2" stroke-dasharray="5,3" />`;
          edgesSvg += `<circle cx="${x2}" cy="${y2}" r="4" fill="rgb(245,158,11)" />`;
          edgesSvg += `<text x="${mx}" y="${(y1 + y2) / 2 - 5}" fill="rgb(251,191,36)" font-size="10" text-anchor="middle">${esc(fk.col)} → ${esc(fk.ref_col)}</text>`;
        }
      }

      let nodesSvg = '';
      for (const t of visible) {
        const p = pos[t.name];
        const fkCols = new Set((t.foreign_keys || []).map(f => f.col));
        nodesSvg += `<g>`;
        nodesSvg += `<rect x="${p.x}" y="${p.y}" width="${p.w}" height="${p.h}" rx="7" fill="rgb(30,41,59)" stroke="rgb(59,130,246)" stroke-width="1.5" />`;
        nodesSvg += `<rect x="${p.x}" y="${p.y}" width="${p.w}" height="30" rx="7" fill="rgb(37,99,235)" />`;
        nodesSvg += `<text x="${p.x + 10}" y="${p.y + 20}" fill="rgb(255,255,255)" font-size="12" font-weight="bold">${esc(t.name)} (${t.rows})</text>`;
        nodesSvg += `<text x="${p.x + 10}" y="${p.y + 48}" fill="rgb(251,191,36)" font-size="11" font-family="monospace">PK id</text>`;
        (t.columns || []).forEach((col, ci) => {
          const cy = p.y + 68 + ci * 20;
          const tag = fkCols.has(col) ? 'FK ' : '   ';
          const colFill = fkCols.has(col) ? 'rgb(56,189,248)' : 'rgb(226,232,240)';
          nodesSvg += `<text x="${p.x + 10}" y="${cy}" fill="${colFill}" font-size="11" font-family="monospace">${tag}${esc(col)}</text>`;
        });
        nodesSvg += `</g>`;
      }

      wrap.innerHTML = `<svg width="${maxW}" height="${maxH}" viewBox="0 0 ${maxW} ${maxH}" style="min-width:100%;">${edgesSvg}${nodesSvg}</svg>`;
    }

    function exportLast(fmt) {
      if (!lastData || !lastData.columns || !lastData.columns.length) {
        showToast(false, 'Dışa aktarılacak veri yok. Önce bir tablo görüntüleyin veya sorgu çalıştırın.');
        return;
      }
      let content = '', mime = 'text/plain', ext = fmt;
      if (fmt === 'csv') {
        mime = 'text/csv;charset=utf-8;';
        content = [lastData.columns.join(','), ...lastData.rows.map(r => r.map(c => `"${String(c).replace(/"/g,'""')}"`).join(','))].join('\n');
      } else if (fmt === 'json') {
        mime = 'application/json';
        const objs = lastData.rows.map(r => Object.fromEntries(lastData.columns.map((c, i) => [c, r[i]])));
        content = JSON.stringify(objs, null, 2);
      } else if (fmt === 'sql') {
        const tn = selectedTable || 'export_table';
        content = lastData.rows.map(r => `INSERT INTO ${tn} VALUES (${r.map(c => `'${String(c).replace(/'/g,"''")}'`).join(', ')});`).join('\n');
      }
      const a = document.createElement('a');
      a.href = URL.createObjectURL(new Blob([content], { type: mime }));
      a.download = `sqlite-luna-export.${ext}`;
      a.click();
    }

    async function loadClusterAndPager() {
      const cr = await fetch('/api/cluster');
      const c = await cr.json();
      document.getElementById('cluster-badge').innerHTML = `<i class="bi bi-diagram-3 me-1"></i>${esc(c.role || 'standalone')}`;
      document.getElementById('cluster-grid').innerHTML = `
        <div class="col-6 col-lg-3"><div class="card stat-card warn shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">Küme Rolü</div><div class="fw-bold">${esc(c.role)}</div></div></div></div>
        <div class="col-6 col-lg-3"><div class="card stat-card shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">Workers</div><div class="fs-4 fw-bold">${c.workers ?? 0}</div></div></div></div>
        <div class="col-6 col-lg-3"><div class="card stat-card info shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">Replica Peers</div><div class="fs-4 fw-bold">${(c.peers || []).length}</div></div></div></div>
        <div class="col-6 col-lg-3"><div class="card stat-card succ shadow-sm"><div class="card-body py-2 px-3"><div class="small text-body-secondary">Tablo / Satır</div><div class="fs-4 fw-bold">${c.tables ?? 0} / ${c.rows ?? 0}</div></div></div></div>
      `;
      const oltp = statsData.oltp_queries || 0;
      const olap = statsData.olap_queries || 0;
      const total = Math.max(oltp + olap, 1);
      const oltpPct = Math.round((oltp / total) * 100);
      const olapPct = 100 - oltpPct;
      document.getElementById('workload-bar').innerHTML = `
        <div class="progress-bar bg-warning text-dark fw-bold" style="width:${oltpPct}%">OLTP ${oltpPct}%</div>
        <div class="progress-bar bg-info text-dark fw-bold" style="width:${olapPct}%">OLAP ${olapPct}%</div>
      `;
      document.getElementById('workload-legend').innerHTML = `<span>OLTP: <strong>${oltp}</strong> sorgu</span><span>OLAP: <strong>${olap}</strong> sorgu</span>`;
      const p = await apiQuery('SHOW PAGER STATS');
      document.getElementById('pager-body').innerHTML = renderResultTable(p, false);
    }
    async function runCheckpoint() {
      const d = await apiQuery('CHECKPOINT');
      showToast(d.ok, d.message);
      await loadClusterAndPager();
      await loadStats();
    }
    async function runBackup() {
      const name = `${activeDb.replace(/\.db$/,'')}_backup.db`;
      const d = await apiQuery(`BACKUP '${name}';`);
      showToast(d.ok, d.message);
    }

    async function refreshAll() {
      await loadDatabases();
      await loadStats();
      await loadTables();
      try {
        const cr = await fetch('/api/cluster');
        const c = await cr.json();
        document.getElementById('cluster-badge').innerHTML = `<i class="bi bi-diagram-3 me-1"></i>${esc(c.role || 'standalone')}`;
      } catch (_) {}
      if (activeTab === 'browse') refreshBrowse();
      else if (activeTab === 'cluster') loadClusterAndPager();
    }

    let settingsModal = null;
    const DEFAULT_SETTINGS = {
      theme: 'dark',
      fontSize: '13',
      pageSize: '50',
      refreshSec: '5',
      batchSize: '500',
      confirmDelete: 'true',
      compactMode: 'false',
    };
    let currentSettings = { ...DEFAULT_SETTINGS };
    function getSettings() {
      return { ...DEFAULT_SETTINGS, ...currentSettings };
    }
    async function loadSettingsFromDb() {
      try {
        const r = await fetch('/api/settings');
        const d = await r.json();
        if (d.ok && d.settings) {
          currentSettings = { ...DEFAULT_SETTINGS, ...d.settings };
        }
      } catch (_) {}
      applySettings();
    }
    function applySettings() {
      const s = getSettings();
      document.documentElement.setAttribute('data-bs-theme', s.theme);
      const icon = document.getElementById('theme-icon');
      if (icon) icon.className = s.theme === 'dark' ? 'bi bi-sun-fill' : 'bi bi-moon-stars-fill';
      const sqlEd = document.getElementById('sql-input');
      if (sqlEd) sqlEd.style.fontSize = `${s.fontSize}px`;
      const impEd = document.getElementById('import-sql');
      if (impEd) impEd.style.fontSize = `${s.fontSize}px`;
      const ps = document.getElementById('page-size');
      if (ps) ps.value = s.pageSize;
      const bs = document.getElementById('batch-chunk-size');
      if (bs) bs.value = s.batchSize;
      document.querySelectorAll('table.table').forEach(t => {
        t.classList.toggle('table-sm', s.compactMode !== 'true');
      });
      const toggle = document.getElementById('auto-refresh-toggle');
      if (toggle && toggle.checked) {
        if (autoRefreshTimer) clearInterval(autoRefreshTimer);
        autoRefreshTimer = setInterval(() => { refreshAll(); }, Number(s.refreshSec) * 1000);
      }
    }
    function openSettingsModal() {
      const s = getSettings();
      document.getElementById('set-theme').value = s.theme;
      document.getElementById('set-font-size').value = s.fontSize;
      document.getElementById('set-page-size').value = s.pageSize;
      document.getElementById('set-refresh-sec').value = s.refreshSec;
      document.getElementById('set-batch-size').value = s.batchSize;
      document.getElementById('set-confirm-delete').checked = s.confirmDelete !== 'false';
      document.getElementById('set-compact-mode').checked = s.compactMode === 'true';
      if (!settingsModal) settingsModal = new bootstrap.Modal(document.getElementById('settingsModal'));
      settingsModal.show();
    }
    async function persistSettings(s) {
      const body = Object.entries(s).map(([k, v]) => `${k}=${v}`).join('\n');
      const r = await fetch('/api/settings', { method: 'POST', body });
      return await r.json();
    }
    async function saveSettings() {
      const s = {
        theme: document.getElementById('set-theme').value,
        fontSize: document.getElementById('set-font-size').value,
        pageSize: document.getElementById('set-page-size').value,
        refreshSec: document.getElementById('set-refresh-sec').value,
        batchSize: document.getElementById('set-batch-size').value,
        confirmDelete: String(document.getElementById('set-confirm-delete').checked),
        compactMode: String(document.getElementById('set-compact-mode').checked),
      };
      currentSettings = s;
      applySettings();
      const d = await persistSettings(s);
      if (settingsModal) settingsModal.hide();
      showToast(d.ok, d.message || 'Ayarlar .db dosyasına kaydedildi.');
    }
    async function resetSettings() {
      currentSettings = { ...DEFAULT_SETTINGS };
      applySettings();
      const d = await persistSettings(currentSettings);
      if (settingsModal) settingsModal.hide();
      showToast(d.ok, 'Varsayılan ayarlar .db dosyasına kaydedildi.');
    }

    document.addEventListener('click', e => {
      const target = e.target.closest('[data-action]');
      if (!target) return;
      const act = target.dataset.action;
      if (act === 'select-table') selectTable(target.dataset.table);
      else if (act === 'struct-table') { selectedTable = target.dataset.table; renderTableTree(); updateBreadcrumb(); switchTab('structure'); }
      else if (act === 'insert-table') { selectedTable = target.dataset.table; renderTableTree(); updateBreadcrumb(); switchTab('insert'); }
      else if (act === 'rename-col') renameColumn(target.dataset.col);
      else if (act === 'drop-col') dropColumn(target.dataset.col);
      else if (act === 'load-saved-query') {
        const q = savedQueriesCache[Number(target.dataset.idx)];
        if (q) document.getElementById('sql-input').value = q.sql;
      } else if (act === 'delete-saved-query') {
        deleteSavedQuery(Number(target.dataset.idx));
      } else if (act === 'toggle-sort') {
        toggleSort(target.dataset.col);
      } else if (act === 'edit-row') {
        openEditRow(Number(target.dataset.idx));
      } else if (act === 'delete-row') {
        deleteRow(target.dataset.id);
      } else if (act === 'load-history') {
        const h = historyItems[Number(target.dataset.idx)];
        if (h !== undefined) document.getElementById('sql-input').value = h;
      } else if (act === 'wizard-preview') {
        previewImportWizard();
      } else if (act === 'wizard-import') {
        runImportWizard();
      } else if (act === 'wizard-clear') {
        clearImportWizard();
      }
    });

    const wizardFileEl = document.getElementById('wizard-file');
    if (wizardFileEl) {
      wizardFileEl.addEventListener('change', e => loadWizardFile(e.target));
    }

    initTheme();
    loadSettingsFromDb();
    renderSnippets();
    refreshAll();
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
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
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

fn get_header_value<'a>(head_part: &'a str, target_name: &str) -> Option<&'a str> {
    head_part.lines().skip(1).find_map(|l| {
        let (name, val) = l.split_once(':')?;
        if name.trim().eq_ignore_ascii_case(target_name) {
            Some(val.trim())
        } else {
            None
        }
    })
}

fn parse_content_length_strict(head_part: &str) -> Result<usize, (&'static str, &'static str)> {
    let mut found: Option<usize> = None;
    for line in head_part.lines().skip(1) {
        if let Some((name, val)) = line.split_once(':') {
            let hn = name.trim();
            if hn.eq_ignore_ascii_case("transfer-encoding") {
                return Err((
                    "501 Not Implemented",
                    "{\"ok\":false,\"error\":\"Transfer-Encoding is not supported\"}",
                ));
            }
            if hn.eq_ignore_ascii_case("content-length") {
                let parsed = val.trim().parse::<usize>().map_err(|_| {
                    (
                        "400 Bad Request",
                        "{\"ok\":false,\"error\":\"Invalid Content-Length header\"}",
                    )
                })?;
                if let Some(prev) = found {
                    if prev != parsed {
                        return Err((
                            "400 Bad Request",
                            "{\"ok\":false,\"error\":\"Conflicting Content-Length headers\"}",
                        ));
                    }
                } else {
                    found = Some(parsed);
                }
            }
        }
    }
    Ok(found.unwrap_or(0))
}

fn is_origin_allowed(origin: &str, host_header: Option<&str>) -> bool {
    if let Ok(allowed_env) = std::env::var("LUNA_CORS_ORIGIN") {
        let trimmed = allowed_env.trim();
        if !trimmed.is_empty() {
            if trimmed == "*" {
                return true;
            }
            if trimmed
                .split(',')
                .any(|o| o.trim().eq_ignore_ascii_case(origin))
            {
                return true;
            }
        }
    }
    let Some(rest) = origin
        .strip_prefix("http://")
        .or_else(|| origin.strip_prefix("https://"))
    else {
        return false;
    };
    let origin_host = rest.split('/').next().unwrap_or("");
    if let Some(host) = host_header {
        if origin_host.eq_ignore_ascii_case(host) {
            return true;
        }
    }
    let host_only = origin_host
        .strip_prefix('[')
        .and_then(|s| s.split(']').next())
        .unwrap_or_else(|| origin_host.split(':').next().unwrap_or(""));
    host_only.eq_ignore_ascii_case("localhost") || host_only == "127.0.0.1" || host_only == "::1"
}

type DbRegistry = Mutex<(String, HashMap<String, Arc<LunaEngine>>)>;

fn handle_http(
    mut stream: TcpStream,
    engine: Arc<LunaEngine>,
    default_db_path: PathBuf,
    rate_map: Arc<Mutex<HashMap<String, (u32, Instant)>>>,
    replica_peers: Arc<Vec<String>>,
    workers: usize,
    cdc: Arc<CdcBroadcaster>,
) {
    const MAX_BODY_SIZE: usize = 1_048_576;
    const MAX_HEADER_SIZE: usize = 65_536;
    const SEC_HDRS: &str = "X-Content-Type-Options: nosniff\r\nX-Frame-Options: DENY\r\nReferrer-Policy: no-referrer\r\n";
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(std::time::Duration::from_secs(5)));
    let peer_ip = stream
        .peer_addr()
        .map(|a| a.ip().to_string())
        .unwrap_or_else(|_| "unknown".into());
    static NEXT_HTTP_SESSION_ID: AtomicU64 = AtomicU64::new(1_000_000_000);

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
                            SEC_HDRS,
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
        let Some(head_end_idx) = header_end else {
            let body = "{\"ok\":false,\"error\":\"Incomplete HTTP request headers\"}";
            let resp = format!(
                "HTTP/1.1 400 Bad Request\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                SEC_HDRS,
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
            return;
        };

        let head_part = String::from_utf8_lossy(&raw[..head_end_idx]).into_owned();
        let origin_hdr = get_header_value(&head_part, "origin");
        let host_hdr = get_header_value(&head_part, "host");
        let cors = match origin_hdr {
            Some(orig) if is_origin_allowed(orig, host_hdr) => format!(
                "{}Access-Control-Allow-Origin: {}\r\nVary: Origin\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type, Authorization, X-API-Key\r\n",
                SEC_HDRS, orig
            ),
            _ => SEC_HDRS.to_string(),
        };

        let content_length = match parse_content_length_strict(&head_part) {
            Ok(cl) => cl,
            Err((err_status, err_body)) => {
                let resp = format!(
                    "HTTP/1.1 {}\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    err_status,
                    cors,
                    err_body.len(),
                    err_body
                );
                let _ = stream.write_all(resp.as_bytes());
                return;
            }
        };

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

        let body_start = head_end_idx + 4;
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

        if raw.len().saturating_sub(body_start) < content_length {
            let body = "{\"ok\":false,\"error\":\"Incomplete HTTP request body\"}";
            let resp = format!(
                "HTTP/1.1 400 Bad Request\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                cors,
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
            return;
        }

        let body_end = body_start + content_length;
        let req = String::from_utf8_lossy(&raw[..body_end]).into_owned();
        let body_part = String::from_utf8_lossy(&raw[body_start..body_end]).into_owned();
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

        // CSRF protection: reject cross-origin mutating requests unless explicitly allowed
        if method == "POST" {
            if let Some(orig) = origin_hdr {
                if !is_origin_allowed(orig, host_hdr) {
                    WAF_BLOCKED.fetch_add(1, Ordering::Relaxed);
                    let body = "{\"ok\":false,\"error\":\"Forbidden cross-origin POST request\"}";
                    let resp = format!(
                        "HTTP/1.1 403 Forbidden\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        cors,
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes());
                    return;
                }
            }
        }

        if path.starts_with("/api/") || path == "/metrics" {
            if let Ok(expected_key) = std::env::var("LUNA_API_KEY") {
                if !expected_key.is_empty() {
                    let authorized = head_part.lines().skip(1).any(|l| {
                        if let Some((hname, hval)) = l.split_once(':') {
                            let hn = hname.trim();
                            let hv = hval.trim();
                            if hn.eq_ignore_ascii_case("x-api-key") {
                                return constant_time_eq(hv.as_bytes(), expected_key.as_bytes());
                            }
                            if hn.eq_ignore_ascii_case("authorization") {
                                return hv
                                    .strip_prefix("Bearer ")
                                    .map(|t| {
                                        constant_time_eq(
                                            t.trim().as_bytes(),
                                            expected_key.as_bytes(),
                                        )
                                    })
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

        if method == "GET" && path == "/api/stream" {
            let query_since = parts[1].split_once('?').and_then(|(_, q)| {
                q.split('&')
                    .find_map(|kv| kv.strip_prefix("since="))
                    .and_then(|v| v.parse::<u64>().ok())
            });
            let header_since = get_header_value(&head_part, "last-event-id")
                .and_then(|v| v.trim().parse::<u64>().ok());
            let mut last_id = query_since.or(header_since).unwrap_or(0);

            let sse_head = format!(
                "HTTP/1.1 200 OK\r\n{}Content-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\nX-Accel-Buffering: no\r\n\r\n: connected\n\n",
                cors
            );
            if stream.write_all(sse_head.as_bytes()).is_err() || stream.flush().is_err() {
                return;
            }
            loop {
                let events = cdc.wait_for_events(last_id, Duration::from_secs(15));
                if events.is_empty() {
                    if stream.write_all(b": keep-alive\n\n").is_err() || stream.flush().is_err() {
                        return;
                    }
                } else {
                    for ev in events {
                        last_id = ev.id;
                        if stream.write_all(ev.to_sse().as_bytes()).is_err() {
                            return;
                        }
                    }
                    if stream.flush().is_err() {
                        return;
                    }
                }
            }
        }

        let db_base_dir = default_db_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."))
            .to_path_buf();
        let default_db_name = default_db_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("luna.db")
            .to_string();

        static DB_REGISTRY: std::sync::OnceLock<DbRegistry> = std::sync::OnceLock::new();
        let registry = DB_REGISTRY.get_or_init(|| {
            let mut m = HashMap::new();
            m.insert(default_db_name.clone(), engine.clone());
            Mutex::new((default_db_name.clone(), m))
        });
        let engine = {
            let g = registry.lock().unwrap_or_else(|e| e.into_inner());
            g.1.get(&g.0).cloned().unwrap_or_else(|| engine.clone())
        };
        let active_db_name = {
            let g = registry.lock().unwrap_or_else(|e| e.into_inner());
            g.0.clone()
        };
        let active_db_full_path = db_base_dir.join(&active_db_name);
        let http_session_id = NEXT_HTTP_SESSION_ID.fetch_add(1, Ordering::Relaxed);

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
                    "{{\"status\":\"ok\",\"engine\":\"sqlite-luna\",\"mode\":\"multiplayer\",\"workers\":{},\"active_db\":\"{}\"}}",
                    workers,
                    json_escape(&active_db_name)
                ),
            )
        } else if method == "GET" && path == "/api/databases" {
            let mut names = vec![default_db_name.clone()];
            if let Ok(rd) = std::fs::read_dir(&db_base_dir) {
                for entry in rd.flatten() {
                    let fname = entry.file_name().to_string_lossy().to_string();
                    if fname.ends_with(".db") && !fname.contains(".tmp") && !names.contains(&fname)
                    {
                        names.push(fname);
                    }
                }
            }
            names.sort();
            let list_json: Vec<String> = names
                .iter()
                .map(|n| format!("\"{}\"", json_escape(n)))
                .collect();
            (
                "200 OK",
                "application/json",
                format!(
                    "{{\"ok\":true,\"active\":\"{}\",\"databases\":[{}]}}",
                    json_escape(&active_db_name),
                    list_json.join(",")
                ),
            )
        } else if method == "POST" && path == "/api/databases/create" {
            let raw_name = body_part.trim().trim_end_matches(".db");
            let valid = !raw_name.is_empty()
                && raw_name.len() <= 64
                && raw_name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
            if !valid {
                (
                    "400 Bad Request",
                    "application/json",
                    "{\"ok\":false,\"message\":\"Geçersiz veritabanı adı (sadece harf, rakam, _, -)\"}".to_string(),
                )
            } else {
                let fname = format!("{}.db", raw_name);
                let full_path = db_base_dir.join(&fname);
                match LunaEngine::open(&full_path) {
                    Ok(new_eng) => {
                        let mut g = registry.lock().unwrap_or_else(|e| e.into_inner());
                        g.1.insert(fname.clone(), Arc::new(new_eng));
                        g.0 = fname.clone();
                        (
                            "200 OK",
                            "application/json",
                            format!(
                                "{{\"ok\":true,\"database\":\"{}\",\"active\":\"{}\",\"message\":\"Veritabanı '{}' oluşturuldu ve aktif edildi.\"}}",
                                json_escape(&fname),
                                json_escape(&fname),
                                json_escape(&fname)
                            ),
                        )
                    }
                    Err(e) => (
                        "500 Internal Server Error",
                        "application/json",
                        format!("{{\"ok\":false,\"message\":\"{}\"}}", json_escape(&e)),
                    ),
                }
            }
        } else if method == "POST" && path == "/api/databases/switch" {
            let raw_name = body_part.trim().trim_end_matches(".db");
            let valid = !raw_name.is_empty()
                && raw_name.len() <= 64
                && raw_name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
            if !valid {
                (
                    "400 Bad Request",
                    "application/json",
                    "{\"ok\":false,\"message\":\"Geçersiz veritabanı adı\"}".to_string(),
                )
            } else {
                let fname = format!("{}.db", raw_name);
                let full_path = db_base_dir.join(&fname);
                let mut g = registry.lock().unwrap_or_else(|e| e.into_inner());
                let open_err = if !g.1.contains_key(&fname) {
                    match LunaEngine::open(&full_path) {
                        Ok(new_eng) => {
                            g.1.insert(fname.clone(), Arc::new(new_eng));
                            None
                        }
                        Err(e) => Some(e),
                    }
                } else {
                    None
                };
                if let Some(err_msg) = open_err {
                    (
                        "500 Internal Server Error",
                        "application/json",
                        format!(
                            "{{\"ok\":false,\"message\":\"Veritabanı '{}' açılamadı: {}\"}}",
                            json_escape(&fname),
                            json_escape(&err_msg)
                        ),
                    )
                } else {
                    g.0 = fname.clone();
                    (
                        "200 OK",
                        "application/json",
                        format!(
                            "{{\"ok\":true,\"active\":\"{}\",\"message\":\"Aktif veritabanı '{}' olarak değiştirildi.\"}}",
                            json_escape(&fname),
                            json_escape(&fname)
                        ),
                    )
                }
            }
        } else if method == "POST" && path == "/api/databases/delete" {
            let raw_name = body_part.trim().trim_end_matches(".db");
            let fname = format!("{}.db", raw_name);
            let valid = !raw_name.is_empty()
                && raw_name.len() <= 64
                && raw_name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
            if !valid || fname == default_db_name {
                (
                    "400 Bad Request",
                    "application/json",
                    "{\"ok\":false,\"message\":\"Varsayılan veritabanı silinemez veya geçersiz ad.\"}".to_string(),
                )
            } else {
                let full_path = db_base_dir.join(&fname);
                let full_str = full_path.to_string_lossy().to_string();
                let mut g = registry.lock().unwrap_or_else(|e| e.into_inner());
                let removed_eng = g.1.remove(&fname);
                drop(removed_eng);
                let sidecars = [
                    full_str.clone(),
                    format!("{}.wal", full_str),
                    format!("{}.lock", full_str),
                    format!("{}.pages", full_str),
                    format!("{}.wal.pages", full_str),
                ];
                let mut delete_errors = Vec::new();
                for path_str in &sidecars {
                    if let Err(e) = std::fs::remove_file(path_str) {
                        if e.kind() != std::io::ErrorKind::NotFound {
                            delete_errors.push(format!("{}: {}", path_str, e));
                        }
                    }
                }
                if g.0 == fname {
                    g.0 = default_db_name.clone();
                }
                if !delete_errors.is_empty() {
                    if full_path.exists() {
                        if let Ok(reopened) = LunaEngine::open(&full_path) {
                            g.1.insert(fname.clone(), Arc::new(reopened));
                        }
                    }
                    (
                        "500 Internal Server Error",
                        "application/json",
                        format!(
                            "{{\"ok\":false,\"active\":\"{}\",\"message\":\"Veritabanı '{}' kısmen silinemedi: {}\"}}",
                            json_escape(&g.0),
                            json_escape(&fname),
                            json_escape(&delete_errors.join("; "))
                        ),
                    )
                } else {
                    (
                        "200 OK",
                        "application/json",
                        format!(
                            "{{\"ok\":true,\"active\":\"{}\",\"message\":\"Veritabanı '{}' silindi.\"}}",
                            json_escape(&g.0),
                            json_escape(&fname)
                        ),
                    )
                }
            }
        } else if method == "GET" && path == "/api/cluster" {
            let peers_env = std::env::var("LUNA_REPLICA_PEERS").unwrap_or_default();
            let peers_list: Vec<String> = peers_env
                .split(',')
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(|s| format!("\"{}\"", json_escape(s)))
                .collect();
            let role = if peers_list.is_empty() {
                "standalone_or_follower"
            } else {
                "leader"
            };
            let tbls = engine.list_tables();
            let table_count = tbls.len();
            let row_count: usize = tbls.iter().map(|(_, _, c)| *c).sum();
            (
                "200 OK",
                "application/json",
                format!(
                    "{{\"status\":\"ok\",\"role\":\"{}\",\"peers\":[{}],\"workers\":{},\"tables\":{},\"rows\":{}}}",
                    role,
                    peers_list.join(","),
                    workers,
                    table_count,
                    row_count
                ),
            )
        } else if method == "POST" && path == "/api/replicate" {
            let res = engine.execute_batch_in_session(&body_part, http_session_id);
            if res.ok {
                cdc.publish_sql(&body_part, &res.message);
            }
            ("200 OK", "application/json", result_to_json(&res))
        } else if method == "POST" && path == "/api/batch" {
            let stmt_count = body_part
                .split(';')
                .filter(|s| !s.trim().is_empty())
                .count();
            let res = engine.execute_batch_in_session(&body_part, http_session_id);
            if res.ok {
                replicate_to_peers(&replica_peers, &body_part);
                cdc.publish_sql(&body_part, &res.message);
            }
            let secs = (res.elapsed_us as f64) / 1_000_000.0;
            let ops_per_sec = if secs > 0.0 {
                ((stmt_count as f64) / secs).round() as u64
            } else {
                stmt_count as u64
            };
            (
                "200 OK",
                "application/json",
                format!(
                    "{{\"ok\":{},\"engine_core\":\"{}\",\"elapsed_us\":{},\"statements\":{},\"ops_per_sec\":{},\"message\":\"{}\"}}",
                    res.ok,
                    res.engine_core,
                    res.elapsed_us,
                    stmt_count,
                    ops_per_sec,
                    json_escape(&res.message)
                ),
            )
        } else if method == "GET" && path == "/api/perf" {
            let active_full_str = active_db_full_path.to_string_lossy().to_string();
            let db_bytes = std::fs::metadata(&active_full_str)
                .map(|m| m.len())
                .unwrap_or(0);
            let pages_bytes = std::fs::metadata(format!("{}.pages", active_full_str))
                .map(|m| m.len())
                .unwrap_or(0);
            let wal_bytes = std::fs::metadata(format!("{}.wal", active_full_str))
                .map(|m| m.len())
                .unwrap_or(0);
            let tbls = engine.list_tables();
            let total_rows: usize = tbls.iter().map(|(_, _, c)| *c).sum();
            let est_mem_bytes = (total_rows as u64) * 96;
            (
                "200 OK",
                "application/json",
                format!(
                    "{{\"db\":\"{}\",\"db_bytes\":{},\"pages_bytes\":{},\"wal_bytes\":{},\"total_rows\":{},\"est_mem_bytes\":{}}}",
                    json_escape(&active_db_name),
                    db_bytes,
                    pages_bytes,
                    wal_bytes,
                    total_rows,
                    est_mem_bytes
                ),
            )
        } else if method == "GET" && path == "/api/settings" {
            let _ = engine.execute_in_session(
                "CREATE TABLE _luna_settings (skey, svalue);",
                http_session_id,
            );
            let res = engine
                .execute_in_session("SELECT skey, svalue FROM _luna_settings;", http_session_id);
            let mut pairs = Vec::new();
            for row in res.rows {
                if row.len() >= 2 && !row[0].is_empty() {
                    pairs.push(format!(
                        "\"{}\":\"{}\"",
                        json_escape(&row[0]),
                        json_escape(&row[1])
                    ));
                }
            }
            (
                "200 OK",
                "application/json",
                format!("{{\"ok\":true,\"settings\":{{{}}}}}", pairs.join(",")),
            )
        } else if method == "POST" && path == "/api/settings" {
            let _ = engine.execute_in_session(
                "CREATE TABLE _luna_settings (skey, svalue);",
                http_session_id,
            );
            let mut saved = 0usize;
            for line in body_part.lines() {
                if let Some((k, v)) = line.split_once('=') {
                    let key = k.trim();
                    let val = v.trim();
                    if !key.is_empty()
                        && key.len() <= 64
                        && key
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
                    {
                        let esc_val = val.replace('\'', "''");
                        let _ = engine.execute_in_session(
                            &format!("DELETE FROM _luna_settings WHERE skey = '{}';", key),
                            http_session_id,
                        );
                        let _ = engine.execute_in_session(
                            &format!(
                                "INSERT INTO _luna_settings VALUES ('{}', '{}');",
                                key, esc_val
                            ),
                            http_session_id,
                        );
                        saved += 1;
                    }
                }
            }
            (
                "200 OK",
                "application/json",
                format!(
                    "{{\"ok\":true,\"saved\":{},\"message\":\"{} ayar .db dosyasına kaydedildi.\"}}",
                    saved, saved
                ),
            )
        } else if method == "GET" && path == "/api/saved-queries" {
            let _ = engine.execute_in_session(
                "CREATE TABLE _luna_saved_queries (qname, qsql);",
                http_session_id,
            );
            let res = engine.execute_in_session(
                "SELECT qname, qsql FROM _luna_saved_queries;",
                http_session_id,
            );
            let items: Vec<String> = res
                .rows
                .iter()
                .filter(|r| r.len() >= 2 && !r[0].is_empty())
                .map(|r| {
                    let decoded_sql = r[1].replace("\\n", "\n");
                    format!(
                        "{{\"name\":\"{}\",\"sql\":\"{}\"}}",
                        json_escape(&r[0]),
                        json_escape(&decoded_sql)
                    )
                })
                .collect();
            (
                "200 OK",
                "application/json",
                format!("{{\"ok\":true,\"queries\":[{}]}}", items.join(",")),
            )
        } else if method == "POST" && path == "/api/saved-queries" {
            let _ = engine.execute_in_session(
                "CREATE TABLE _luna_saved_queries (qname, qsql);",
                http_session_id,
            );
            if let Some((name_raw, sql_raw)) = body_part.split_once('\n') {
                let qname = name_raw
                    .trim()
                    .replace(['\r', '\n'], "")
                    .replace('\'', "''");
                let qsql = sql_raw
                    .trim()
                    .replace('\r', "")
                    .replace('\n', "\\n")
                    .replace('\'', "''");
                if !qname.is_empty() && !qsql.is_empty() {
                    let _ = engine.execute_in_session(
                        &format!("DELETE FROM _luna_saved_queries WHERE qname = '{}';", qname),
                        http_session_id,
                    );
                    let ins = engine.execute_in_session(
                        &format!(
                            "INSERT INTO _luna_saved_queries VALUES ('{}', '{}');",
                            qname, qsql
                        ),
                        http_session_id,
                    );
                    (
                        "200 OK",
                        "application/json",
                        format!(
                            "{{\"ok\":{},\"message\":\"Sorgu '{}' .db dosyasına kaydedildi.\"}}",
                            ins.ok,
                            json_escape(name_raw.trim())
                        ),
                    )
                } else {
                    (
                        "400 Bad Request",
                        "application/json",
                        "{\"ok\":false,\"message\":\"Sorgu adı ve SQL boş olamaz.\"}".to_string(),
                    )
                }
            } else {
                (
                    "400 Bad Request",
                    "application/json",
                    "{\"ok\":false,\"message\":\"Beklenen format: ad\\nsql\"}".to_string(),
                )
            }
        } else if method == "POST" && path == "/api/saved-queries/delete" {
            let _ = engine.execute_in_session(
                "CREATE TABLE _luna_saved_queries (qname, qsql);",
                http_session_id,
            );
            let qname = body_part
                .trim()
                .replace(['\r', '\n'], "")
                .replace('\'', "''");
            if qname.is_empty() {
                (
                    "400 Bad Request",
                    "application/json",
                    "{\"ok\":false,\"message\":\"Sorgu adı boş olamaz.\"}".to_string(),
                )
            } else {
                let del = engine.execute_in_session(
                    &format!("DELETE FROM _luna_saved_queries WHERE qname = '{}';", qname),
                    http_session_id,
                );
                (
                    "200 OK",
                    "application/json",
                    format!(
                        "{{\"ok\":{},\"message\":\"Kayıtlı sorgu '{}' silindi.\"}}",
                        del.ok,
                        json_escape(body_part.trim())
                    ),
                )
            }
        } else if method == "GET" && path == "/api/schema" {
            let info = engine.schema_details();
            let tables_json: Vec<String> = info
                .tables
                .iter()
                .map(|t| {
                    let cols: Vec<String> = t
                        .columns
                        .iter()
                        .map(|c| format!("\"{}\"", json_escape(c)))
                        .collect();
                    let fks: Vec<String> = t
                        .foreign_keys
                        .iter()
                        .map(|fk| {
                            format!(
                                "{{\"col\":\"{}\",\"ref_table\":\"{}\",\"ref_col\":\"{}\"}}",
                                json_escape(&fk.col_name),
                                json_escape(&fk.ref_table),
                                json_escape(&fk.ref_col)
                            )
                        })
                        .collect();
                    format!(
                        "{{\"name\":\"{}\",\"columns\":[{}],\"rows\":{},\"foreign_keys\":[{}]}}",
                        json_escape(&t.name),
                        cols.join(","),
                        t.row_count,
                        fks.join(",")
                    )
                })
                .collect();
            let views_json: Vec<String> = info
                .views
                .iter()
                .map(|(n, s)| {
                    format!(
                        "{{\"name\":\"{}\",\"sql\":\"{}\"}}",
                        json_escape(n),
                        json_escape(s)
                    )
                })
                .collect();
            let idxs_json: Vec<String> = info
                .indexes
                .iter()
                .map(|ix| {
                    format!(
                        "{{\"name\":\"{}\",\"kind\":\"{}\",\"table\":\"{}\",\"column\":\"{}\"}}",
                        json_escape(&ix.name),
                        ix.kind,
                        json_escape(&ix.table_name),
                        json_escape(&ix.col_name)
                    )
                })
                .collect();
            (
                "200 OK",
                "application/json",
                format!(
                    "{{\"ok\":true,\"tables\":[{}],\"views\":[{}],\"indexes\":[{}]}}",
                    tables_json.join(","),
                    views_json.join(","),
                    idxs_json.join(",")
                ),
            )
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
            let res = engine.execute_batch_in_session(&body_part, http_session_id);
            if res.ok {
                replicate_to_peers(&replica_peers, &body_part);
                cdc.publish_sql(&body_part, &res.message);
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

const MAX_TCP_LINE_BYTES: usize = 1_048_576;

fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>, String> {
    let mut buf = Vec::new();
    let n = reader
        .take((max_bytes + 1) as u64)
        .read_until(b'\n', &mut buf)
        .map_err(|e| format!("Read error: {}", e))?;
    if n == 0 {
        return Ok(None);
    }
    if buf.len() > max_bytes {
        return Err(format!(
            "Request line exceeds maximum allowed size ({} bytes)",
            max_bytes
        ));
    }
    Ok(Some(String::from_utf8_lossy(&buf).into_owned()))
}

fn handle_tcp_client(
    stream: TcpStream,
    engine: Arc<LunaEngine>,
    replica_peers: Arc<Vec<String>>,
    cdc: Arc<CdcBroadcaster>,
) {
    let idle_secs = std::env::var("LUNA_TCP_IDLE_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&s| s > 0)
        .unwrap_or(60);
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(idle_secs)));
    let _ = stream.set_write_timeout(Some(std::time::Duration::from_secs(10)));
    let Ok(cloned) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(cloned);
    let mut writer = stream;
    static NEXT_TCP_SESSION_ID: AtomicU64 = AtomicU64::new(1);
    let session_id = NEXT_TCP_SESSION_ID.fetch_add(1, Ordering::Relaxed);
    let expected_key = std::env::var("LUNA_API_KEY").unwrap_or_default();
    let mut authenticated = expected_key.is_empty();
    loop {
        let line = match read_bounded_line(&mut reader, MAX_TCP_LINE_BYTES) {
            Ok(Some(l)) => l,
            Ok(None) => break,
            Err(err_msg) => {
                let _ = writeln!(
                    writer,
                    "{{\"ok\":false,\"error\":\"{}\"}}",
                    json_escape(&err_msg)
                );
                let _ = writer.flush();
                break;
            }
        };
        let sql = line.trim();
        if sql.eq_ignore_ascii_case("QUIT") || sql.eq_ignore_ascii_case("EXIT") {
            break;
        }
        if !sql.is_empty() {
            if !authenticated {
                if let Some((cmd, key)) = sql.split_once(' ') {
                    if cmd.eq_ignore_ascii_case("AUTH")
                        && constant_time_eq(key.trim().as_bytes(), expected_key.as_bytes())
                    {
                        authenticated = true;
                        let _ = writeln!(writer, "{{\"ok\":true,\"message\":\"Authenticated\"}}");
                        let _ = writer.flush();
                        continue;
                    }
                }
                let _ = writeln!(writer, "{{\"ok\":false,\"error\":\"Unauthorized\"}}");
                let _ = writer.flush();
            } else {
                let res = engine.execute_batch_in_session(sql, session_id);
                if res.ok {
                    replicate_to_peers(&replica_peers, sql);
                    cdc.publish_sql(sql, &res.message);
                }
                let json = result_to_json(&res);
                let _ = writeln!(writer, "{}", json);
                let _ = writer.flush();
            }
        }
    }
}

#[cfg(windows)]
fn user_data_dir() -> Option<PathBuf> {
    std::env::var_os("LOCALAPPDATA")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
}

#[cfg(target_os = "macos")]
fn user_data_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .map(|home| home.join("Library").join("Application Support"))
}

#[cfg(all(unix, not(target_os = "macos")))]
fn user_data_dir() -> Option<PathBuf> {
    std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| {
            std::env::var_os("HOME")
                .map(PathBuf::from)
                .map(|home| home.join(".local").join("share"))
        })
}

#[cfg(not(any(unix, windows)))]
fn user_data_dir() -> Option<PathBuf> {
    None
}

fn default_database_path() -> PathBuf {
    user_data_dir()
        .map(|dir| dir.join("sqlite-luna").join("luna.db"))
        .unwrap_or_else(|| PathBuf::from("luna.db"))
}

fn resolve_database_path(
    cli_path: Option<PathBuf>,
    env_path: Option<PathBuf>,
    default_path: PathBuf,
) -> PathBuf {
    cli_path.or(env_path).unwrap_or(default_path)
}

fn main() {
    START_TIME.get_or_init(Instant::now);
    let cli_db_path = std::env::args_os().nth(1).map(PathBuf::from);
    let env_db_path = std::env::var_os("LUNA_DB_PATH")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from);
    let db_path = resolve_database_path(cli_db_path, env_db_path, default_database_path());
    if let Some(parent) = db_path.parent().filter(|path| !path.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).unwrap_or_else(|e| {
            panic!(
                "Failed to create database directory '{}': {}",
                parent.display(),
                e
            )
        });
    }
    let engine = Arc::new(LunaEngine::open(&db_path).expect("Failed to open database"));
    let cdc = Arc::new(CdcBroadcaster::new(512));

    let workers = std::env::var("LUNA_WORKERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(32);
    let http_pool = Arc::new(ThreadPool::new(workers));
    let tcp_pool = Arc::new(ThreadPool::new(workers));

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

    let bind_host = std::env::var("LUNA_BIND_ADDR")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "127.0.0.1".to_string());
    let is_loopback = bind_host == "127.0.0.1" || bind_host == "::1" || bind_host == "localhost";
    let has_api_key = std::env::var("LUNA_API_KEY")
        .map(|k| !k.trim().is_empty())
        .unwrap_or(false);
    let allow_unauth_remote = std::env::var("LUNA_ALLOW_UNAUTHENTICATED_REMOTE")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let allow_plaintext_remote = std::env::var("LUNA_ALLOW_INSECURE_PLAINTEXT")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    if !is_loopback && !has_api_key && !allow_unauth_remote {
        eprintln!(
            "[sqlite-luna-server] Refusing to bind on non-loopback '{}' without LUNA_API_KEY. Set LUNA_API_KEY or bind to 127.0.0.1.",
            bind_host
        );
        std::process::exit(1);
    }
    if !is_loopback && !allow_plaintext_remote {
        eprintln!(
            "[sqlite-luna-server] Refusing plaintext listener on non-loopback '{}' (no native TLS). Place a TLS reverse proxy in front and bind to 127.0.0.1, or set LUNA_ALLOW_INSECURE_PLAINTEXT=1 explicitly.",
            bind_host
        );
        std::process::exit(1);
    }

    let web_engine = Arc::clone(&engine);
    let web_pool = Arc::clone(&http_pool);
    let web_peers = Arc::clone(&replica_peers);
    let web_cdc = Arc::clone(&cdc);
    let web_db_path = db_path.clone();
    let rate_map = Arc::new(Mutex::new(HashMap::<String, (u32, Instant)>::new()));
    let web_bind = format!("{}:7432", bind_host);
    thread::spawn(move || {
        let listener = TcpListener::bind(&web_bind).expect("Failed to bind Web UI on 7432");
        println!(
            "[sqlite-luna-server] Web Paneli + WAF: http://{} (workers: {})",
            web_bind, workers
        );
        for stream in listener.incoming().flatten() {
            let eng = Arc::clone(&web_engine);
            let rm = Arc::clone(&rate_map);
            let peers = Arc::clone(&web_peers);
            let cdc_h = Arc::clone(&web_cdc);
            let dbp = web_db_path.clone();
            web_pool.execute(move || handle_http(stream, eng, dbp, rm, peers, workers, cdc_h));
        }
    });

    let tcp_bind = format!("{}:7433", bind_host);
    let tcp_listener = TcpListener::bind(&tcp_bind).expect("Failed to bind TCP on 7433");
    println!(
        "[sqlite-luna-server] TCP Sunucu: {} (DB: {})",
        tcp_bind,
        db_path.display()
    );
    for stream in tcp_listener.incoming().flatten() {
        let eng = Arc::clone(&engine);
        let peers = Arc::clone(&replica_peers);
        let cdc_t = Arc::clone(&cdc);
        tcp_pool.execute(move || handle_tcp_client(stream, eng, peers, cdc_t));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_database_path_precedence() {
        let fallback = PathBuf::from("default.db");
        let configured = PathBuf::from("configured.db");
        let cli = PathBuf::from("explicit.db");

        assert_eq!(
            resolve_database_path(None, None, fallback.clone()),
            fallback
        );
        assert_eq!(
            resolve_database_path(None, Some(configured.clone()), PathBuf::new()),
            configured
        );
        assert_eq!(
            resolve_database_path(Some(cli.clone()), Some(configured), PathBuf::new()),
            cli
        );
    }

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
        // https:// must be rejected rather than silently downgraded to plaintext HTTP
        assert_eq!(
            parse_replica_peers("http://10.0.0.2:7432, https://10.0.0.3:7432/ , 10.0.0.4:7432"),
            vec!["10.0.0.2:7432", "10.0.0.4:7432"]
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

    #[test]
    fn test_read_bounded_line_normal_oversized_and_unterminated() {
        let mut cursor = std::io::Cursor::new(b"SELECT 1;\n".to_vec());
        let line = read_bounded_line(&mut cursor, 64).unwrap();
        assert_eq!(line.as_deref(), Some("SELECT 1;\n"));
        assert_eq!(read_bounded_line(&mut cursor, 64).unwrap(), None);

        // Oversized line with newline
        let mut long_with_nl = vec![b'A'; 100];
        long_with_nl.push(b'\n');
        let mut c2 = std::io::Cursor::new(long_with_nl);
        let err = read_bounded_line(&mut c2, 64).unwrap_err();
        assert!(err.contains("exceeds maximum allowed size"));

        // Unterminated oversized input (no newline)
        let long_unterminated = vec![b'B'; 100];
        let mut c3 = std::io::Cursor::new(long_unterminated);
        let err2 = read_bounded_line(&mut c3, 64).unwrap_err();
        assert!(err2.contains("exceeds maximum allowed size"));
    }

    #[test]
    fn test_web_studio_pro_html_integrity() {
        assert!(WEB_HTML.contains("pane-schema"));
        assert!(WEB_HTML.contains("renderErDiagram"));
        assert!(WEB_HTML.contains("loadSavedQueries"));
        assert!(WEB_HTML.contains("saveCurrentQuery"));
        assert!(WEB_HTML.contains("deleteSavedQuery"));
        assert!(WEB_HTML.contains("perf-cache-body"));
        assert!(WEB_HTML.contains("clearQueryCache"));
        assert!(WEB_HTML.contains("/api/schema"));
        assert!(WEB_HTML.contains("/api/saved-queries/delete"));
        assert!(WEB_HTML.contains("configureApiKey"));
        // Ensure inline onclick XSS sinks were replaced with delegated data-action attributes
        assert!(!WEB_HTML.contains("onclick=\"toggleSort("));
        assert!(!WEB_HTML.contains("onclick=\"deleteRow("));
        assert!(!WEB_HTML.contains("onclick='document.getElementById(\"sql-input\")"));
    }

    #[test]
    fn test_web_studio_import_wizard_html_and_xss_safety() {
        assert!(WEB_HTML.contains("id=\"import-wizard-card\""));
        assert!(WEB_HTML.contains("id=\"wizard-file\""));
        assert!(WEB_HTML.contains("id=\"wizard-table\""));
        assert!(WEB_HTML.contains("id=\"wizard-format\""));
        assert!(WEB_HTML.contains("id=\"wizard-input\""));
        assert!(WEB_HTML.contains("id=\"wizard-preview-table\""));
        assert!(WEB_HTML.contains("data-action=\"wizard-preview\""));
        assert!(WEB_HTML.contains("data-action=\"wizard-import\""));
        assert!(WEB_HTML.contains("data-action=\"wizard-clear\""));
        assert!(WEB_HTML.contains("function sanitizeSqlIdent("));
        assert!(WEB_HTML.contains("function parseCsvText("));
        assert!(WEB_HTML.contains("function parseWizardData("));
        assert!(WEB_HTML.contains("function previewImportWizard("));
        assert!(WEB_HTML.contains("async function runImportWizard("));
        assert!(WEB_HTML.contains("parsed.rows.slice(0, 5)"));
        assert!(WEB_HTML.contains("CREATE TABLE ${parsed.tableName}"));
        assert!(WEB_HTML.contains("INSERT INTO ${parsed.tableName}"));
        // Ensure no inline onclick handlers were introduced for the wizard
        assert!(!WEB_HTML.contains("onclick=\"previewImportWizard("));
        assert!(!WEB_HTML.contains("onclick=\"runImportWizard("));
        assert!(!WEB_HTML.contains("onclick=\"clearImportWizard("));
    }

    #[test]
    fn test_security_http_smuggling_origin_csrf_and_json_escape() {
        assert!(
            parse_content_length_strict("POST /api/query HTTP/1.1\r\nContent-Length: 10").is_ok()
        );
        assert!(parse_content_length_strict(
            "POST /api/query HTTP/1.1\r\nTransfer-Encoding: chunked"
        )
        .is_err());
        assert!(parse_content_length_strict(
            "POST /api/query HTTP/1.1\r\nContent-Length: 10\r\nContent-Length: 20"
        )
        .is_err());

        assert!(is_origin_allowed(
            "http://127.0.0.1:7432",
            Some("127.0.0.1:7432")
        ));
        assert!(is_origin_allowed(
            "http://localhost:7432",
            Some("127.0.0.1:7432")
        ));
        assert!(!is_origin_allowed(
            "https://evil.example.com",
            Some("127.0.0.1:7432")
        ));

        assert_eq!(json_escape("a\x00b\x1fc"), "a\\u0000b\\u001fc");
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secrex"));
        assert!(!constant_time_eq(b"secret", b"short"));
    }

    #[test]
    fn test_cdc_broadcaster_ring_buffer_and_pubsub() {
        let ops = extract_cdc_ops(
            "SELECT * FROM users; INSERT INTO users (id, name) VALUES (1, 'a'); UPDATE users SET name='b' WHERE id=1; DELETE FROM users WHERE id=1;",
        );
        assert_eq!(ops.len(), 3);
        assert_eq!(ops[0].0, "INSERT");
        assert_eq!(ops[0].1, "users");
        assert_eq!(ops[1].0, "UPDATE");
        assert_eq!(ops[1].1, "users");
        assert_eq!(ops[2].0, "DELETE");
        assert_eq!(ops[2].1, "users");

        let cdc = Arc::new(CdcBroadcaster::new(2));
        let e1 = cdc.publish("INSERT", "t1", "INSERT INTO t1 VALUES (1)", "ok");
        let e2 = cdc.publish("UPDATE", "t1", "UPDATE t1 SET a=2", "ok");
        let e3 = cdc.publish("DELETE", "t1", "DELETE FROM t1", "ok");
        assert_eq!(e1.id, 1);
        assert_eq!(e2.id, 2);
        assert_eq!(e3.id, 3);
        // Ring buffer capacity is 2 -> e1 evicted, e2 and e3 remain
        let all = cdc.events_since(0);
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].id, 2);
        assert_eq!(all[1].id, 3);

        // Pub-sub wakeup across threads
        let cdc_pub = Arc::clone(&cdc);
        let pub_handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(30));
            cdc_pub.publish_sql("INSERT INTO orders VALUES (42);", "1 row inserted");
        });
        let received = cdc.wait_for_events(3, Duration::from_secs(2));
        pub_handle.join().unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].id, 4);
        assert_eq!(received[0].op, "INSERT");
        assert_eq!(received[0].table, "orders");
        let sse = received[0].to_sse();
        assert!(sse.starts_with("id: 4\nevent: cdc\ndata: "));
        assert!(sse.ends_with("\n\n"));
    }

    #[test]
    fn test_cdc_sse_http_stream_endpoint() {
        let dir = std::env::temp_dir().join(format!(
            "luna_cdc_sse_test_{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let db_path = dir.join("cdc.db").to_string_lossy().to_string();
        let engine = Arc::new(LunaEngine::open(&db_path).unwrap());
        let cdc = Arc::new(CdcBroadcaster::new(64));
        let rate_map = Arc::new(Mutex::new(HashMap::<String, (u32, Instant)>::new()));
        let peers = Arc::new(Vec::<String>::new());

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let srv_engine = Arc::clone(&engine);
        let srv_cdc = Arc::clone(&cdc);
        let srv_db_path = PathBuf::from(db_path);
        let srv = thread::spawn(move || {
            if let Ok((stream, _)) = listener.accept() {
                handle_http(stream, srv_engine, srv_db_path, rate_map, peers, 4, srv_cdc);
            }
        });

        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        client
            .write_all(b"GET /api/stream HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .unwrap();
        client.flush().unwrap();

        // Publish an event shortly after connecting
        let cdc_pub = Arc::clone(&cdc);
        let pub_t = thread::spawn(move || {
            thread::sleep(Duration::from_millis(40));
            cdc_pub.publish_sql("INSERT INTO items VALUES (1, 'luna');", "1 row inserted");
        });

        let mut buf = vec![0u8; 4096];
        let mut collected = String::new();
        for _ in 0..8 {
            match client.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    collected.push_str(&String::from_utf8_lossy(&buf[..n]));
                    if collected.contains("event: cdc") && collected.contains("\"table\":\"items\"")
                    {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        drop(client);
        pub_t.join().unwrap();
        // Wake server loop if still waiting so thread exits cleanly
        cdc.publish("DELETE", "items", "DELETE FROM items", "ok");
        let _ = srv.join();
        let _ = std::fs::remove_dir_all(&dir);

        assert!(collected.contains("HTTP/1.1 200 OK"));
        assert!(collected.contains("Content-Type: text/event-stream"));
        assert!(collected.contains(": connected"));
        assert!(collected.contains("event: cdc"));
        assert!(collected.contains("\"op\":\"INSERT\""));
        assert!(collected.contains("\"table\":\"items\""));
    }

    #[test]
    fn test_web_studio_pro_cdc_live_tail_html() {
        assert!(WEB_HTML.contains("data-tab=\"stream\""));
        assert!(WEB_HTML.contains("Canlı Akış"));
        assert!(WEB_HTML.contains("id=\"pane-stream\""));
        assert!(WEB_HTML.contains("id=\"cdc-feed-body\""));
        assert!(WEB_HTML.contains("/api/stream"));
        assert!(WEB_HTML.contains("startCdcStream"));
        assert!(WEB_HTML.contains("stopCdcStream"));
        assert!(WEB_HTML.contains("renderCdcFeed"));
    }
}
