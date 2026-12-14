use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;

fn print_help() {
    println!("sqlite-luna-client Komutları:");
    println!("  .help              Bu yardım menüsünü gösterir");
    println!("  .tables            Tabloları listeler (SHOW TABLES;)");
    println!("  .stats             Çift çekirdek istatistiklerini gösterir");
    println!("  .quit / .exit      İstemciden çıkar");
    println!("SQL Örnekleri:");
    println!("  CREATE TABLE docs (data);");
    println!("  INSERT INTO docs VALUES ('{{\"name\":\"Ali\",\"role\":\"Admin\"}}');");
    println!("  SELECT * FROM docs WHERE data->>'role' = 'Admin';");
    println!("  UPDATE docs SET data = '{{\"name\":\"Ali\",\"role\":\"User\"}}' WHERE id = 1;");
    println!("  DELETE FROM docs WHERE id = 1;");
    println!("  DROP TABLE docs;");
}

fn extract_str(json: &str, key: &str) -> String {
    let pat = format!("\"{}\":\"", key);
    if let Some(i) = json.find(&pat) {
        let rest = &json[i + pat.len()..];
        if let Some(end) = rest.find('"') {
            return rest[..end].replace("\\\"", "\"");
        }
    }
    String::new()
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
            cur.push(ch);
            esc = false;
            continue;
        }
        if ch == '\\' {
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

fn extract_columns(json: &str) -> Vec<String> {
    let pat = "\"columns\":[";
    if let Some(i) = json.find(pat) {
        let rest = &json[i + pat.len()..];
        if let Some(end) = rest.find(']') {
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
    let mut depth = 0;
    let mut start = None;
    for (idx, ch) in rest.char_indices() {
        if ch == '[' {
            if depth == 0 {
                start = Some(idx + 1);
            }
            depth += 1;
        } else if ch == ']' {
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
    }
    rows
}

fn print_formatted_response(json: &str) {
    let core = extract_str(json, "engine_core");
    let msg = extract_str(json, "message");
    let us = extract_num(json, "elapsed_us");
    let cols = extract_columns(json);
    let rows = extract_rows(json);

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
    println!("[{}] {} ({} µs)", core, msg, us);
}

fn send_sql(stream: &mut TcpStream, reader: &mut BufReader<TcpStream>, sql: &str) -> bool {
    if writeln!(stream, "{}", sql).is_err() || stream.flush().is_err() {
        eprintln!("Bağlantı koptu.");
        return false;
    }
    let mut resp = String::new();
    if reader.read_line(&mut resp).unwrap_or(0) == 0 {
        eprintln!("Sunucu bağlantıyı kapattı.");
        return false;
    }
    print_formatted_response(resp.trim());
    true
}

fn parse_args(args: &[String]) -> (String, Option<String>, Option<String>) {
    let mut positional = Vec::new();
    let mut key = None;
    let mut i = 1;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--key" {
            if i + 1 >= args.len() {
                eprintln!("--key parametresi için değer gerekli.");
                std::process::exit(1);
            }
            key = Some(args[i + 1].clone());
            i += 2;
        } else if let Some(val) = arg.strip_prefix("--key=") {
            key = Some(val.to_string());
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
    (addr, one_shot, key)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (addr, one_shot_sql, cli_key) = parse_args(&args);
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

    if let Some(sql) = one_shot_sql {
        let _ = send_sql(&mut stream, &mut reader, &sql);
        return;
    }

    println!(
        "sqlite-luna-client bağlandı -> {} (yardım için: .help)",
        addr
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
                if !send_sql(&mut stream, &mut reader, "SHOW TABLES;") {
                    break;
                }
                continue;
            }
            if trimmed.eq_ignore_ascii_case(".stats") {
                if !send_sql(&mut stream, &mut reader, "SHOW TABLES;") {
                    break;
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
            if !send_sql(&mut stream, &mut reader, &sql) {
                break;
            }
        }
    }
}
