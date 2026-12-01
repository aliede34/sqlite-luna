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
    println!("{}", resp.trim());
    true
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let addr = args.get(1).cloned().unwrap_or_else(|| "127.0.0.1:7433".to_string());
    let mut stream = TcpStream::connect(&addr).unwrap_or_else(|e| {
        eprintln!("Sunucuya bağlanılamadı ({}): {}", addr, e);
        std::process::exit(1);
    });
    let mut reader = BufReader::new(stream.try_clone().unwrap());

    if let Some(one_shot_sql) = args.get(2) {
        let _ = send_sql(&mut stream, &mut reader, one_shot_sql);
        return;
    }

    println!("sqlite-luna-client bağlandı -> {} (yardım için: .help)", addr);
    let stdin = io::stdin();
    let mut stdout = io::stdout();

    loop {
        print!("luna> ");
        let _ = stdout.flush();

        let mut input = String::new();
        if stdin.read_line(&mut input).unwrap_or(0) == 0 {
            break;
        }
        let trimmed = input.trim();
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
            if !send_sql(&mut stream, &mut reader, "SELECT COUNT(*) FROM users;") {
                break;
            }
            continue;
        }

        if !send_sql(&mut stream, &mut reader, trimmed) {
            break;
        }
    }
}
