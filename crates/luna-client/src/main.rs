use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputMode {
    Table,
    Csv,
    Json,
}

impl OutputMode {
    fn as_str(self) -> &'static str {
        match self {
            OutputMode::Table => "table",
            OutputMode::Csv => "csv",
            OutputMode::Json => "json",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "table" => Some(OutputMode::Table),
            "csv" => Some(OutputMode::Csv),
            "json" => Some(OutputMode::Json),
            _ => None,
        }
    }
}

struct ReplState {
    timing_on: bool,
    mode: OutputMode,
    last_result: Option<(Vec<String>, Vec<Vec<String>>)>,
}

impl Default for ReplState {
    fn default() -> Self {
        Self {
            timing_on: true,
            mode: OutputMode::Table,
            last_result: None,
        }
    }
}

fn print_help() {
    println!("sqlite-luna-client Komutları:");
    println!("  .help                   Bu yardım menüsünü gösterir");
    println!("  .tables                 Tabloları listeler (SHOW TABLES;)");
    println!(
        "  .stats                  Tablolar, MVCC önbellek ve Pager istatistiklerini gösterir"
    );
    println!("  .cache                  MVCC sorgu önbelleği istatistiklerini gösterir (SHOW CACHE STATS;)");
    println!("  .pager                  4 KB binary pager / buffer pool istatistiklerini gösterir");
    println!("  .versions               MVCC sürüm geçmişini gösterir (SHOW VERSIONS;)");
    println!("  .timing [on|off]        Sorgu süre bilgisini (µs) açar veya kapatır");
    println!("  .mode [table|csv|json]  Çıktı biçimini değiştirir (varsayılan: table)");
    println!("  .export <dosya.csv>     Son sorgu sonucunu RFC-4180 CSV olarak kaydeder");
    println!("  .quit / .exit           İstemciden çıkar");
    println!();
    println!("SQL Örnekleri:");
    println!("  CREATE TABLE users (name TEXT NOT NULL, role TEXT, score INT);");
    println!("  INSERT INTO users VALUES ('Ali', 'Admin', 98);");
    println!("  SELECT UPPER(name) AS ad, CASE WHEN score >= 90 THEN 'A' ELSE 'B' END AS notu FROM users;");
    println!(
        "  WITH top_users AS (SELECT * FROM users WHERE score >= 80) SELECT * FROM top_users;"
    );
    println!("  PREPARE by_role AS SELECT * FROM users WHERE role = ?;");
    println!("  EXECUTE by_role('Admin');");
    println!("  SHOW CACHE STATS;  |  CLEAR CACHE;  |  VERIFY PAGER;");
}

fn unescape_json_char(ch: char) -> char {
    match ch {
        'n' => '\n',
        'r' => '\r',
        't' => '\t',
        '"' => '"',
        '\\' => '\\',
        other => other,
    }
}

fn extract_str(json: &str, key: &str) -> String {
    let pat = format!("\"{}\":\"", key);
    let Some(i) = json.find(&pat) else {
        return String::new();
    };
    let rest = &json[i + pat.len()..];
    let mut out = String::new();
    let mut esc = false;
    for ch in rest.chars() {
        if esc {
            out.push(unescape_json_char(ch));
            esc = false;
        } else if ch == '\\' {
            esc = true;
        } else if ch == '"' {
            break;
        } else {
            out.push(ch);
        }
    }
    out
}

fn extract_num(json: &str, key: &str) -> String {
    let pat = format!("\"{}\":", key);
    if let Some(i) = json.find(&pat) {
        let rest = &json[i + pat.len()..];
        let end = rest.find([',', '}']).unwrap_or(rest.len());
        return rest[..end].trim().to_string();
    }
    String::new()
}

fn parse_str_array(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut in_str = false;
    let mut esc = false;
    let mut cur = String::new();
    for ch in raw.chars() {
        if esc {
            cur.push(unescape_json_char(ch));
            esc = false;
            continue;
        }
        if in_str && ch == '\\' {
            esc = true;
            continue;
        }
        if ch == '"' {
            if in_str {
                out.push(cur.clone());
                cur.clear();
            }
            in_str = !in_str;
        } else if in_str {
            cur.push(ch);
        }
    }
    out
}

fn find_matching_bracket(s: &str) -> Option<usize> {
    let mut depth = 0usize;
    let mut in_str = false;
    let mut esc = false;
    for (idx, ch) in s.char_indices() {
        if in_str {
            if esc {
                esc = false;
            } else if ch == '\\' {
                esc = true;
            } else if ch == '"' {
                in_str = false;
            }
            continue;
        }
        match ch {
            '"' => in_str = true,
            '[' => depth += 1,
            ']' => {
                if depth == 0 {
                    return Some(idx);
                }
                depth -= 1;
            }
            _ => {}
        }
    }
    None
}

fn extract_columns(json: &str) -> Vec<String> {
    let pat = "\"columns\":[";
    if let Some(i) = json.find(pat) {
        let rest = &json[i + pat.len()..];
        if let Some(end) = find_matching_bracket(rest) {
            return parse_str_array(&rest[..end]);
        }
    }
    Vec::new()
}

fn extract_rows(json: &str) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    let pat = "\"rows\":[";
    let Some(i) = json.find(pat) else {
        return rows;
    };
    let rest = &json[i + pat.len()..];
    let mut depth = 0usize;
    let mut start = None;
    let mut in_str = false;
    let mut esc = false;
    for (idx, ch) in rest.char_indices() {
        if in_str {
            if esc {
                esc = false;
            } else if ch == '\\' {
                esc = true;
            } else if ch == '"' {
                in_str = false;
            }
            continue;
        }
        match ch {
            '"' => in_str = true,
            '[' => {
                if depth == 0 {
                    start = Some(idx + 1);
                }
                depth += 1;
            }
            ']' => {
                if depth == 0 {
                    break;
                }
                depth -= 1;
                if depth == 0 {
                    if let Some(s) = start {
                        rows.push(parse_str_array(&rest[s..idx]));
                    }
                    start = None;
                }
            }
            _ => {}
        }
    }
    rows
}

fn csv_escape_field(val: &str) -> String {
    if val.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", val.replace('"', "\"\""))
    } else {
        val.to_string()
    }
}

fn format_csv(cols: &[String], rows: &[Vec<String>]) -> String {
    let mut out = String::new();
    if !cols.is_empty() {
        let hdr: Vec<String> = cols.iter().map(|c| csv_escape_field(c)).collect();
        out.push_str(&hdr.join(","));
        out.push('\n');
    }
    for r in rows {
        let line: Vec<String> = (0..cols.len())
            .map(|i| {
                let val = r.get(i).map(|s| s.as_str()).unwrap_or("");
                csv_escape_field(val)
            })
            .collect();
        out.push_str(&line.join(","));
        out.push('\n');
    }
    out
}

fn export_csv_file(path: &str, cols: &[String], rows: &[Vec<String>]) -> io::Result<usize> {
    let content = format_csv(cols, rows);
    fs::write(path, content)?;
    Ok(rows.len())
}

fn print_formatted_response(json: &str, state: &mut ReplState) {
    let core = extract_str(json, "engine_core");
    let msg = extract_str(json, "message");
    let us = extract_num(json, "elapsed_us");
    let cols = extract_columns(json);
    let rows = extract_rows(json);

    if !cols.is_empty() {
        state.last_result = Some((cols.clone(), rows.clone()));
    }

    match state.mode {
        OutputMode::Json => {
            println!("{}", json);
            return;
        }
        OutputMode::Csv => {
            if !cols.is_empty() {
                print!("{}", format_csv(&cols, &rows));
                if state.timing_on {
                    eprintln!("[{}] {} ({} µs)", core, msg, us);
                }
            } else if state.timing_on {
                println!("[{}] {} ({} µs)", core, msg, us);
            } else {
                println!("[{}] {}", core, msg);
            }
            return;
        }
        OutputMode::Table => {}
    }

    if !cols.is_empty() {
        let mut widths: Vec<usize> = cols.iter().map(|c| c.chars().count()).collect();
        for r in &rows {
            for (i, cell) in r.iter().enumerate() {
                if i < widths.len() {
                    widths[i] = widths[i].max(cell.chars().count());
                }
            }
        }
        let sep: String = widths
            .iter()
            .map(|w| "-".repeat(*w + 2))
            .collect::<Vec<_>>()
            .join("+");
        println!("+{}+", sep);
        let hdr: String = cols
            .iter()
            .enumerate()
            .map(|(i, c)| format!(" {:width$} ", c, width = widths[i]))
            .collect::<Vec<_>>()
            .join("|");
        println!("|{}|", hdr);
        println!("+{}+", sep);
        for r in &rows {
            let line: String = (0..cols.len())
                .map(|i| {
                    let val = r.get(i).map(|s| s.as_str()).unwrap_or("");
                    format!(" {:width$} ", val, width = widths[i])
                })
                .collect::<Vec<_>>()
                .join("|");
            println!("|{}|", line);
        }
        println!("+{}+", sep);
    }
    if state.timing_on {
        println!("[{}] {} ({} µs)", core, msg, us);
    } else {
        println!("[{}] {}", core, msg);
    }
}

fn send_sql(
    stream: &mut TcpStream,
    reader: &mut BufReader<TcpStream>,
    sql: &str,
    state: &mut ReplState,
) -> bool {
    if writeln!(stream, "{}", sql).is_err() || stream.flush().is_err() {
        eprintln!("Bağlantı koptu.");
        return false;
    }
    let mut resp = String::new();
    if reader.read_line(&mut resp).unwrap_or(0) == 0 {
        eprintln!("Sunucu bağlantıyı kapattı.");
        return false;
    }
    print_formatted_response(resp.trim(), state);
    true
}

fn parse_args(
    args: &[String],
) -> Result<(String, Option<String>, Option<String>, OutputMode), String> {
    let mut positional = Vec::new();
    let mut key = None;
    let mut mode = OutputMode::Table;
    let mut i = 1;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--key" {
            if i + 1 >= args.len() {
                return Err("--key parametresi için değer gerekli.".to_string());
            }
            key = Some(args[i + 1].clone());
            i += 2;
        } else if let Some(val) = arg.strip_prefix("--key=") {
            key = Some(val.to_string());
            i += 1;
        } else if arg == "--mode" {
            if i + 1 >= args.len() {
                return Err("--mode parametresi için değer gerekli (table|csv|json).".to_string());
            }
            mode = OutputMode::parse(&args[i + 1])
                .ok_or_else(|| format!("Geçersiz --mode değeri: {}", args[i + 1]))?;
            i += 2;
        } else if let Some(val) = arg.strip_prefix("--mode=") {
            mode =
                OutputMode::parse(val).ok_or_else(|| format!("Geçersiz --mode değeri: {}", val))?;
            i += 1;
        } else {
            positional.push(arg.clone());
            i += 1;
        }
    }
    let addr = positional
        .first()
        .cloned()
        .unwrap_or_else(|| "127.0.0.1:7433".to_string());
    let one_shot = positional.get(1).cloned();
    Ok((addr, one_shot, key, mode))
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (addr, one_shot_sql, cli_key, initial_mode) = parse_args(&args).unwrap_or_else(|e| {
        eprintln!("{}", e);
        std::process::exit(1);
    });
    let api_key = cli_key.or_else(|| {
        std::env::var("LUNA_API_KEY")
            .ok()
            .filter(|k| !k.trim().is_empty())
    });

    let mut stream = TcpStream::connect(&addr).unwrap_or_else(|e| {
        eprintln!("Sunucuya bağlanılamadı ({}): {}", addr, e);
        std::process::exit(1);
    });
    let mut reader = BufReader::new(stream.try_clone().unwrap());

    if let Some(key) = api_key {
        if writeln!(stream, "AUTH {}", key).is_err() || stream.flush().is_err() {
            eprintln!("Kimlik doğrulama isteği gönderilemedi.");
            std::process::exit(1);
        }
        let mut auth_resp = String::new();
        if reader.read_line(&mut auth_resp).unwrap_or(0) == 0 {
            eprintln!("Sunucu kimlik doğrulama sırasında bağlantıyı kapattı.");
            std::process::exit(1);
        }
        if !auth_resp.contains("\"ok\":true") {
            eprintln!("Kimlik doğrulama başarısız: {}", auth_resp.trim());
            std::process::exit(1);
        }
    }

    let mut state = ReplState {
        mode: initial_mode,
        ..ReplState::default()
    };

    if let Some(sql) = one_shot_sql {
        let _ = send_sql(&mut stream, &mut reader, &sql, &mut state);
        return;
    }

    println!(
        "sqlite-luna-client bağlandı -> {} [mod: {}] (yardım için: .help)",
        addr,
        state.mode.as_str()
    );
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    let mut buffer = String::new();

    loop {
        if buffer.is_empty() {
            print!("luna> ");
        } else {
            print!("   -> ");
        }
        let _ = stdout.flush();

        let mut input = String::new();
        if stdin.read_line(&mut input).unwrap_or(0) == 0 {
            break;
        }
        let trimmed = input.trim();
        if buffer.is_empty() {
            if trimmed.is_empty() {
                continue;
            }
            if trimmed.eq_ignore_ascii_case(".help") || trimmed.eq_ignore_ascii_case("HELP") {
                print_help();
                continue;
            }
            if trimmed.eq_ignore_ascii_case(".quit")
                || trimmed.eq_ignore_ascii_case(".exit")
                || trimmed.eq_ignore_ascii_case("EXIT")
                || trimmed.eq_ignore_ascii_case("QUIT")
            {
                let _ = writeln!(stream, "EXIT");
                break;
            }
            if trimmed.eq_ignore_ascii_case(".tables") {
                if !send_sql(&mut stream, &mut reader, "SHOW TABLES;", &mut state) {
                    break;
                }
                continue;
            }
            if trimmed.eq_ignore_ascii_case(".cache") {
                if !send_sql(&mut stream, &mut reader, "SHOW CACHE STATS;", &mut state) {
                    break;
                }
                continue;
            }
            if trimmed.eq_ignore_ascii_case(".pager") {
                if !send_sql(&mut stream, &mut reader, "SHOW PAGER STATS;", &mut state) {
                    break;
                }
                continue;
            }
            if trimmed.eq_ignore_ascii_case(".versions") {
                if !send_sql(&mut stream, &mut reader, "SHOW VERSIONS;", &mut state) {
                    break;
                }
                continue;
            }
            if trimmed.eq_ignore_ascii_case(".stats") {
                if !send_sql(&mut stream, &mut reader, "SHOW TABLES;", &mut state)
                    || !send_sql(&mut stream, &mut reader, "SHOW CACHE STATS;", &mut state)
                    || !send_sql(&mut stream, &mut reader, "SHOW PAGER STATS;", &mut state)
                {
                    break;
                }
                continue;
            }
            if trimmed.eq_ignore_ascii_case(".timing")
                || trimmed
                    .get(..8)
                    .map(|p| p.eq_ignore_ascii_case(".timing "))
                    .unwrap_or(false)
            {
                let arg = trimmed.get(7..).unwrap_or("").trim();
                if arg.is_empty() {
                    println!(
                        "Süre gösterimi: {}",
                        if state.timing_on {
                            "açık (on)"
                        } else {
                            "kapalı (off)"
                        }
                    );
                } else if arg.eq_ignore_ascii_case("on") {
                    state.timing_on = true;
                    println!("Süre gösterimi açıldı.");
                } else if arg.eq_ignore_ascii_case("off") {
                    state.timing_on = false;
                    println!("Süre gösterimi kapatıldı.");
                } else {
                    eprintln!("Kullanım: .timing [on|off]");
                }
                continue;
            }
            if trimmed.eq_ignore_ascii_case(".mode")
                || trimmed
                    .get(..6)
                    .map(|p| p.eq_ignore_ascii_case(".mode "))
                    .unwrap_or(false)
            {
                let arg = trimmed.get(5..).unwrap_or("").trim();
                if arg.is_empty() {
                    println!("Aktif çıktı modu: {}", state.mode.as_str());
                } else if let Some(m) = OutputMode::parse(arg) {
                    state.mode = m;
                    println!("Çıktı modu değiştirildi: {}", state.mode.as_str());
                } else {
                    eprintln!("Kullanım: .mode [table|csv|json]");
                }
                continue;
            }
            if trimmed.eq_ignore_ascii_case(".export")
                || trimmed
                    .get(..8)
                    .map(|p| p.eq_ignore_ascii_case(".export "))
                    .unwrap_or(false)
            {
                let path = trimmed.get(7..).unwrap_or("").trim();
                if path.is_empty() {
                    eprintln!("Kullanım: .export <dosya.csv>");
                    continue;
                }
                match &state.last_result {
                    Some((cols, rows)) => match export_csv_file(path, cols, rows) {
                        Ok(n) => println!("{} satır '{}' dosyasına aktarıldı.", n, path),
                        Err(e) => eprintln!("CSV aktarım hatası ({}): {}", path, e),
                    },
                    None => {
                        eprintln!("Dışa aktarılacak sorgu sonucu yok. Önce bir SELECT sorgusu çalıştırın.");
                    }
                }
                continue;
            }
        }

        if !trimmed.is_empty() {
            if !buffer.is_empty() {
                buffer.push(' ');
            }
            buffer.push_str(trimmed);
        }

        if buffer.trim_end().ends_with(';') {
            let sql = buffer.trim().to_string();
            buffer.clear();
            if !send_sql(&mut stream, &mut reader, &sql, &mut state) {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_columns_and_rows_with_brackets_and_escapes() {
        let json = r#"{"ok":true,"engine_core":"OLTP-Core","message":"2 satır","elapsed_us":42,"columns":["id","vec","note"],"rows":[["1","[0.1, 0.2]","say \"hi\""],["2","[0.3, 0.4]","line1\nline2"]]}"#;
        assert_eq!(extract_str(json, "engine_core"), "OLTP-Core");
        assert_eq!(extract_num(json, "elapsed_us"), "42");
        assert_eq!(extract_columns(json), vec!["id", "vec", "note"]);
        let rows = extract_rows(json);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0], vec!["1", "[0.1, 0.2]", "say \"hi\""]);
        assert_eq!(rows[1], vec!["2", "[0.3, 0.4]", "line1\nline2"]);
    }

    #[test]
    fn test_format_csv_and_export_file() {
        let cols = vec!["id".to_string(), "name".to_string(), "bio".to_string()];
        let rows = vec![
            vec![
                "1".to_string(),
                "Ali, Veli".to_string(),
                "says \"ok\"".to_string(),
            ],
            vec!["2".to_string(), "Ayşe".to_string(), "plain".to_string()],
        ];
        let csv = format_csv(&cols, &rows);
        assert_eq!(
            csv,
            "id,name,bio\n1,\"Ali, Veli\",\"says \"\"ok\"\"\"\n2,Ayşe,plain\n"
        );

        let path =
            std::env::temp_dir().join(format!("luna_cli_export_test_{}.csv", std::process::id()));
        let path_str = path.to_string_lossy().to_string();
        let count = export_csv_file(&path_str, &cols, &rows).expect("csv export");
        assert_eq!(count, 2);
        let disk = fs::read_to_string(&path).expect("read exported csv");
        assert_eq!(disk, csv);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn test_parse_args_positional_key_and_mode() {
        let args: Vec<String> = vec![
            "sqlite-luna-client",
            "--key",
            "secret123",
            "--mode=csv",
            "127.0.0.1:7433",
            "SHOW TABLES;",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let (addr, sql, key, mode) = parse_args(&args).expect("parse ok");
        assert_eq!(addr, "127.0.0.1:7433");
        assert_eq!(sql.as_deref(), Some("SHOW TABLES;"));
        assert_eq!(key.as_deref(), Some("secret123"));
        assert_eq!(mode, OutputMode::Csv);

        let bad_args: Vec<String> = vec!["sqlite-luna-client", "--mode", "xml"]
            .into_iter()
            .map(String::from)
            .collect();
        assert!(parse_args(&bad_args).is_err());
    }
}
