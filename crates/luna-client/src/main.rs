use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;

fn main() {
    let addr = std::env::args().nth(1).unwrap_or_else(|| "127.0.0.1:7433".to_string());
    let mut stream = TcpStream::connect(&addr).unwrap_or_else(|e| {
        eprintln!("Sunucuya bağlanılamadı ({}): {}", addr, e);
        std::process::exit(1);
    });
    println!("sqlite-luna-client bağlandı -> {} (çıkmak için: EXIT)", addr);

    let mut reader = BufReader::new(stream.try_clone().unwrap());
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
        if writeln!(stream, "{}", trimmed).is_err() || stream.flush().is_err() {
            eprintln!("Bağlantı koptu.");
            break;
        }
        if trimmed.eq_ignore_ascii_case("EXIT") || trimmed.eq_ignore_ascii_case("QUIT") {
            break;
        }

        let mut resp = String::new();
        if reader.read_line(&mut resp).unwrap_or(0) == 0 {
            eprintln!("Sunucu bağlantıyı kapattı.");
            break;
        }
        println!("{}", resp.trim());
    }
}
