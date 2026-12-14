use luna_core::LunaEngine;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

static ENV_LOCK: Mutex<()> = Mutex::new(());
static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDbPaths {
    db: PathBuf,
    wal: PathBuf,
    wal_tmp: PathBuf,
    lock: PathBuf,
}

impl TempDbPaths {
    fn new(name: &str) -> Self {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let db = std::env::temp_dir().join(format!("luna_crash_{}_{}_{}.db", name, pid, seq));
        let wal = PathBuf::from(format!("{}.wal", db.display()));
        let wal_tmp = PathBuf::from(format!("{}.wal.tmp", db.display()));
        let lock = PathBuf::from(format!("{}.lock", db.display()));
        let paths = Self {
            db,
            wal,
            wal_tmp,
            lock,
        };
        paths.cleanup();
        paths
    }

    fn cleanup(&self) {
        let _ = fs::remove_file(&self.db);
        let _ = fs::remove_file(&self.wal);
        let _ = fs::remove_file(&self.wal_tmp);
        let _ = fs::remove_file(&self.lock);
    }
}

impl Drop for TempDbPaths {
    fn drop(&mut self) {
        self.cleanup();
    }
}

#[test]
fn test_truncated_plaintext_chk_wal_line_rejection_and_recovery() {
    let _env_guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("LUNA_DB_KEY");

    let paths = TempDbPaths::new("chk_trunc");
    {
        let eng = LunaEngine::open(&paths.db).expect("initial open failed");
        assert!(eng.execute("CREATE TABLE items (name, qty)").ok);
        assert!(eng.execute("INSERT INTO items VALUES ('bolt', 10)").ok);
    }

    let original_wal = fs::read_to_string(&paths.wal).expect("read wal");
    assert!(original_wal.contains("CHK:"));

    // Case 1: Mid-write truncated CHK: header without payload
    {
        let mut corrupted = original_wal.clone();
        corrupted.push_str("CHK:dead\n");
        fs::write(&paths.wal, &corrupted).expect("write truncated header wal");
        let res = LunaEngine::open(&paths.db);
        assert!(res.is_err(), "expected truncated CHK header to be rejected");
        let _ = fs::remove_file(&paths.lock);
    }

    // Case 2: Mid-write truncated CHK: line with mismatched CRC32
    {
        let mut corrupted = original_wal.clone();
        corrupted.push_str("CHK:12345678:INSERT INTO items VALUES ('nut\n");
        fs::write(&paths.wal, &corrupted).expect("write truncated payload wal");
        let res = LunaEngine::open(&paths.db);
        assert!(
            res.is_err(),
            "expected truncated CHK payload with bad CRC to be rejected"
        );
        let _ = fs::remove_file(&paths.lock);
    }

    // Case 3: Recover by truncating back to the last valid CHK: line
    {
        fs::write(&paths.wal, &original_wal).expect("restore valid wal");
        let eng = LunaEngine::open(&paths.db).expect("recovery open failed");
        let sel = eng.execute("SELECT name, qty FROM items");
        assert!(sel.ok);
        assert_eq!(sel.rows, vec![vec!["bolt", "10"]]);
    }
}

#[test]
fn test_truncated_encrypted_enc2_wal_line_rejection() {
    let _env_guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("LUNA_DB_KEY", "crash_recovery_secret_key");

    let paths = TempDbPaths::new("enc2_trunc");
    {
        let eng = LunaEngine::open(&paths.db).expect("initial encrypted open failed");
        assert!(eng.execute("CREATE TABLE vault (secret)").ok);
        assert!(eng.execute("INSERT INTO vault VALUES ('alpha')").ok);
    }

    let original_wal = fs::read_to_string(&paths.wal).expect("read encrypted wal");
    let non_empty_lines: Vec<&str> = original_wal
        .lines()
        .filter(|l| !l.trim().is_empty())
        .collect();
    assert!(!non_empty_lines.is_empty());
    assert!(non_empty_lines.iter().all(|l| l.starts_with("ENC2:")));

    // Case 1: Chop off the last 12 hex characters of the last ENC2: line
    {
        let mut truncated = original_wal.trim_end().to_string();
        assert!(truncated.len() > 20);
        truncated.truncate(truncated.len() - 12);
        truncated.push('\n');
        fs::write(&paths.wal, &truncated).expect("write truncated ENC2 wal");

        let res = LunaEngine::open(&paths.db);
        assert!(
            res.is_err(),
            "expected truncated ENC2 WAL line to be rejected"
        );
        let _ = fs::remove_file(&paths.lock);
    }

    // Case 2: Append a partial ENC2: prefix/nonce without tag/ciphertext
    {
        let mut truncated = original_wal.clone();
        truncated.push_str("ENC2:00112233445566778899aabb:deadbeef\n");
        fs::write(&paths.wal, &truncated).expect("write partial ENC2 wal");

        let res = LunaEngine::open(&paths.db);
        assert!(
            res.is_err(),
            "expected incomplete ENC2 WAL line to be rejected"
        );
        let _ = fs::remove_file(&paths.lock);
    }

    std::env::remove_var("LUNA_DB_KEY");
}

#[test]
fn test_leftover_wal_tmp_from_interrupted_compact_recovers_cleanly() {
    let _env_guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("LUNA_DB_KEY");

    let paths = TempDbPaths::new("wal_tmp");
    {
        let eng = LunaEngine::open(&paths.db).expect("open failed");
        assert!(eng.execute("CREATE TABLE users (name, role)").ok);
        assert!(
            eng.execute("INSERT INTO users VALUES ('alice', 'admin')")
                .ok
        );
        assert!(eng.execute("INSERT INTO users VALUES ('bob', 'user')").ok);
        assert!(eng.execute("DELETE FROM users WHERE id = 2").ok);
    }

    // Simulate interrupted COMPACT leaving behind a partial/corrupted .wal.tmp
    fs::write(
        &paths.wal_tmp,
        "CHK:00000000:CORRUPTED PARTIAL COMPACT OUTPUT\nENC2:bad\n",
    )
    .expect("write leftover wal.tmp");
    assert!(paths.wal_tmp.exists());

    // LunaEngine::open must ignore/recover cleanly from the intact .wal
    let eng2 = LunaEngine::open(&paths.db).expect("reopen with leftover wal.tmp failed");
    let sel = eng2.execute("SELECT id, name, role FROM users ORDER BY id ASC");
    assert!(sel.ok);
    assert_eq!(sel.rows, vec![vec!["1", "alice", "admin"]]);
}

#[test]
fn test_stale_lock_file_with_dead_pid_cleaned_up_on_open() {
    let _env_guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("LUNA_DB_KEY");

    let paths = TempDbPaths::new("stale_lock");
    {
        let eng = LunaEngine::open(&paths.db).expect("initial open failed");
        assert!(eng.execute("CREATE TABLE notes (body)").ok);
        assert!(
            eng.execute("INSERT INTO notes VALUES ('survives crash')")
                .ok
        );
    }
    assert!(!paths.lock.exists(), "lock should be removed on Drop");

    // Simulate a crashed process leaving behind a stale lock file with a dead PID
    let dead_pid = 999_999_999u32;
    fs::write(&paths.lock, format!("{}", dead_pid)).expect("write stale lock");
    assert!(paths.lock.exists());

    let eng2 = LunaEngine::open(&paths.db).expect("open should clean up stale lock");
    assert!(paths.lock.exists(), "new active lock should be present");
    let lock_pid: u32 = fs::read_to_string(&paths.lock)
        .expect("read new lock")
        .trim()
        .parse()
        .expect("parse new lock pid");
    assert_eq!(lock_pid, std::process::id());

    let sel = eng2.execute("SELECT body FROM notes");
    assert!(sel.ok);
    assert_eq!(sel.rows, vec![vec!["survives crash"]]);
}

struct XorShift64(u64);

impl XorShift64 {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_range(&mut self, upper: usize) -> usize {
        (self.next() as usize) % upper
    }
}

#[test]
fn test_fuzz_250_malformed_sql_strings_never_panic_and_engine_stays_usable() {
    let _env_guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("LUNA_DB_KEY");

    let paths = TempDbPaths::new("fuzz_sql");
    let eng = LunaEngine::open(&paths.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE fuzz_base (k, v)").ok);
    assert!(eng.execute("INSERT INTO fuzz_base VALUES ('ok', '1')").ok);

    let tokens = [
        "SELECT",
        "INSERT",
        "INTO",
        "VALUES",
        "UPDATE",
        "SET",
        "DELETE",
        "FROM",
        "WHERE",
        "CREATE",
        "TABLE",
        "DROP",
        "ALTER",
        "JOIN",
        "ON",
        "ORDER",
        "BY",
        "GROUP",
        "HAVING",
        "LIMIT",
        "OFFSET",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "COMPACT",
        "EXPLAIN",
        "PRAGMA",
        "AND",
        "OR",
        "NOT",
        "NULL",
        "TRUE",
        "FALSE",
        "fuzz_base",
        "missing_tbl",
        "*",
        "(",
        ")",
        "[",
        "]",
        "{",
        "}",
        ",",
        ";",
        "=",
        "!=",
        "<>",
        "<=",
        ">=",
        "'",
        "\"",
        "\\",
        "--",
        "/*",
        "*/",
        "\0",
        "\n",
        "\r",
        "12345",
        "-99999999999999999999999",
        "NaN",
        "''",
        "\"\"",
    ];

    let mut rng = XorShift64(0x5EED_C0DE_CAFE_BABEu64);

    // Fixed pathological cases first
    let fixed_cases = vec![
        "".to_string(),
        "   \t\n\r  ".to_string(),
        "'unterminated single quote".to_string(),
        "\"unterminated double quote".to_string(),
        "SELECT 'embedded\0null' FROM fuzz_base".to_string(),
        "INSERT INTO fuzz_base VALUES ('a\0b', 'c\0d')".to_string(),
        "SELECT ((((((((((".to_string(),
        "SELECT ))))))))))".to_string(),
        "INSERT INTO".to_string(),
        "UPDATE fuzz_base SET".to_string(),
        "DELETE FROM".to_string(),
        "SELECT FROM WHERE ORDER BY GROUP BY HAVING LIMIT".to_string(),
        format!("SELECT * FROM {}", "x".repeat(12_000)),
        format!(
            "INSERT INTO fuzz_base VALUES ('{}', '1')",
            "Z".repeat(12_000)
        ),
        "SELECT '\u{1F980}\u{0000}\u{FFFF}' FROM fuzz_base; ; ;".to_string(),
    ];

    let mut total_executed = 0usize;
    for sql in &fixed_cases {
        let _ = eng.execute(sql);
        let _ = eng.execute_batch(sql);
        total_executed += 1;
    }

    // 250+ randomized malformed/partial SQL strings
    for i in 0..250 {
        let len = 1 + rng.next_range(18);
        let mut sql = String::new();
        for _ in 0..len {
            let tok = tokens[rng.next_range(tokens.len())];
            sql.push_str(tok);
            if rng.next_range(3) != 0 {
                sql.push(' ');
            }
        }
        // Periodically inject unmatched quotes, null bytes, or oversized tokens
        if i % 7 == 0 {
            sql.push('\'');
        }
        if i % 11 == 0 {
            sql.push('\0');
        }
        if i % 13 == 0 {
            sql.push('"');
        }
        if i % 29 == 0 {
            sql.push_str(&"A".repeat(4096));
        }

        let _ = eng.execute(&sql);
        if i % 5 == 0 {
            let _ = eng.execute_batch(&sql);
        }
        total_executed += 1;
    }

    assert!(total_executed >= 250);

    // Clean up any open transaction left by fuzzing, then verify engine remains usable
    let _ = eng.execute("ROLLBACK");
    assert!(eng.execute("CREATE TABLE post_fuzz (id_tag, score)").ok);
    assert!(
        eng.execute("INSERT INTO post_fuzz VALUES ('healthy', 100)")
            .ok
    );
    let sel = eng.execute("SELECT id_tag, score FROM post_fuzz");
    assert!(sel.ok);
    assert_eq!(sel.rows, vec![vec!["healthy", "100"]]);

    let base_sel = eng.execute("SELECT k, v FROM fuzz_base");
    assert!(base_sel.ok);
    assert!(base_sel
        .rows
        .contains(&vec!["ok".to_string(), "1".to_string()]));
}
