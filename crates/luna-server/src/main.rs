use luna_core::{LunaEngine, QueryResult};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;

const WEB_HTML: &str = r#"<!DOCTYPE html>
<html lang="tr">
<head>
  <meta charset="utf-8">
  <title>sqlite-luna — Web Yönetim Paneli</title>
  <style>
    * { box-sizing: border-box; }
    body { font-family: system-ui, -apple-system, sans-serif; background: #0b1120; color: #e2e8f0; margin: 0; padding: 24px; }
    .container { max-width: 960px; margin: 0 auto; }
    h1 { color: #38bdf8; margin-top: 0; }
    .stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 12px; margin-bottom: 20px; }
    .card { background: #1e293b; padding: 14px; border-radius: 8px; border: 1px solid #334155; }
    .card .label { font-size: 12px; color: #94a3b8; }
    .card .val { font-size: 22px; font-weight: 700; color: #f8fafc; margin-top: 4px; }
    textarea { width: 100%; height: 90px; background: #0f172a; color: #f8fafc; border: 1px solid #334155; border-radius: 8px; padding: 12px; font-family: monospace; font-size: 14px; }
    .actions { display: flex; gap: 10px; margin: 10px 0 20px; flex-wrap: wrap; }
    button { background: #0284c7; color: #fff; border: none; padding: 10px 18px; border-radius: 6px; cursor: pointer; font-weight: 600; }
    button:hover { background: #0369a1; }
    button.sec { background: #334155; }
    button.sec:hover { background: #475569; }
    table { width: 100%; border-collapse: collapse; background: #1e293b; border-radius: 8px; overflow: hidden; margin-top: 12px; }
    th, td { padding: 10px 14px; text-align: left; border-bottom: 1px solid #334155; font-size: 14px; }
    th { background: #020617; color: #94a3b8; }
    .meta { font-size: 13px; color: #38bdf8; margin-top: 8px; }
  </style>
</head>
<body>
  <div class="container">
    <h1>sqlite-luna — Çift Çekirdekli Veritabanı Paneli</h1>
    <div class="stats" id="stats"></div>
    <textarea id="sql" placeholder="SQL yazın... Örn: CREATE TABLE users (name, role);"></textarea>
    <div class="actions">
      <button onclick="runQuery()">Çalıştır</button>
      <button class="sec" onclick="setSql('SHOW TABLES;')">Tabloları Göster</button>
      <button class="sec" onclick="setSql('CREATE TABLE users (name, role);')">Örnek Tablo Oluştur</button>
      <button class="sec" onclick="setSql(&quot;INSERT INTO users VALUES ('Ali', 'Admin');&quot;)">Örnek Kayıt Ekle</button>
      <button class="sec" onclick="setSql('SELECT * FROM users;')">Kayıtları Listele</button>
    </div>
    <div id="meta" class="meta"></div>
    <div id="result"></div>
  </div>
  <script>
    function setSql(s) { document.getElementById('sql').value = s; }
    async function loadStats() {
      const r = await fetch('/api/stats');
      const d = await r.json();
      document.getElementById('stats').innerHTML = `
        <div class="card"><div class="label">Tablo Sayısı</div><div class="val">${d.table_count}</div></div>
        <div class="card"><div class="label">Toplam Satır</div><div class="val">${d.total_rows}</div></div>
        <div class="card"><div class="label">OLTP Çekirdek</div><div class="val">${d.oltp_queries}</div></div>
        <div class="card"><div class="label">OLAP Çekirdek</div><div class="val">${d.olap_queries}</div></div>
        <div class="card"><div class="label">WAL Yazma</div><div class="val">${d.wal_writes}</div></div>
      `;
    }
    async function runQuery() {
      const sql = document.getElementById('sql').value;
      const r = await fetch('/api/query', { method: 'POST', body: sql });
      const d = await r.json();
      document.getElementById('meta').textContent = `[${d.engine_core}] ${d.message} (${d.elapsed_us} µs)`;
      if (d.columns && d.columns.length > 0) {
        let h = '<table><thead><tr>' + d.columns.map(c => `<th>${c}</th>`).join('') + '</tr></thead><tbody>';
        h += d.rows.map(row => '<tr>' + row.map(cell => `<td>${cell}</td>`).join('') + '</tr>').join('');
        h += '</tbody></table>';
        document.getElementById('result').innerHTML = h;
      } else {
        document.getElementById('result').innerHTML = '';
      }
      loadStats();
    }
    loadStats();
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
    let cols: Vec<String> = r.columns.iter().map(|c| format!("\"{}\"", json_escape(c))).collect();
    let rows: Vec<String> = r
        .rows
        .iter()
        .map(|row| {
            let cells: Vec<String> = row.iter().map(|c| format!("\"{}\"", json_escape(c))).collect();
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

fn handle_http(mut stream: TcpStream, engine: Arc<LunaEngine>) {
    let mut buf = [0u8; 8192];
    let Ok(n) = stream.read(&mut buf) else {
        return;
    };
    if n == 0 {
        return;
    }
    let req = String::from_utf8_lossy(&buf[..n]);
    let mut lines = req.lines();
    let first = lines.next().unwrap_or("");
    let parts: Vec<&str> = first.split_whitespace().collect();
    if parts.len() < 2 {
        return;
    }
    let method = parts[0];
    let path = parts[1];

    let (status, ctype, body) = if method == "GET" && path == "/" {
        ("200 OK", "text/html; charset=utf-8", WEB_HTML.to_string())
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
    } else if method == "POST" && path == "/api/query" {
        let body_part = req.split("\r\n\r\n").nth(1).unwrap_or("");
        let res = engine.execute(body_part);
        ("200 OK", "application/json", result_to_json(&res))
    } else {
        ("404 Not Found", "text/plain", "Not Found".to_string())
    };

    let resp = format!(
        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        status,
        ctype,
        body.len(),
        body
    );
    let _ = stream.write_all(resp.as_bytes());
}

fn handle_tcp_client(stream: TcpStream, engine: Arc<LunaEngine>) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut writer = stream;
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap_or(0) > 0 {
        let sql = line.trim();
        if sql.eq_ignore_ascii_case("QUIT") || sql.eq_ignore_ascii_case("EXIT") {
            break;
        }
        if !sql.is_empty() {
            let res = engine.execute(sql);
            let json = result_to_json(&res);
            let _ = writeln!(writer, "{}", json);
            let _ = writer.flush();
        }
        line.clear();
    }
}

fn main() {
    let db_path = std::env::args().nth(1).unwrap_or_else(|| "luna.db".to_string());
    let engine = Arc::new(LunaEngine::open(&db_path).expect("Failed to open database"));

    let web_engine = Arc::clone(&engine);
    thread::spawn(move || {
        let listener = TcpListener::bind("0.0.0.0:7432").expect("Failed to bind Web UI on 7432");
        println!("[sqlite-luna-server] Web Paneli: http://127.0.0.1:7432");
        for stream in listener.incoming().flatten() {
            let eng = Arc::clone(&web_engine);
            thread::spawn(move || handle_http(stream, eng));
        }
    });

    let tcp_listener = TcpListener::bind("0.0.0.0:7433").expect("Failed to bind TCP on 7433");
    println!("[sqlite-luna-server] TCP Sunucu: 127.0.0.1:7433 (DB: {})", db_path);
    for stream in tcp_listener.incoming().flatten() {
        let eng = Arc::clone(&engine);
        thread::spawn(move || handle_tcp_client(stream, eng));
    }
}
