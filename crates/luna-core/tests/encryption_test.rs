use luna_core::LunaEngine;
use std::fs;
use std::path::PathBuf;

#[test]
fn test_luna_db_key_encryption_across_execute_batch_compact_and_open() {
    let pid = std::process::id();
    let db_path = std::env::temp_dir().join(format!("luna_enc_test_{}.db", pid));
    let wal_path = PathBuf::from(format!("{}.wal", db_path.display()));
    let _ = fs::remove_file(&db_path);
    let _ = fs::remove_file(&wal_path);

    std::env::set_var("LUNA_DB_KEY", "super_secret_test_key_123");

    {
        let eng = LunaEngine::open(&db_path).expect("open failed");
        assert!(eng.execute("CREATE TABLE secrets (k, v)").ok);
        assert!(
            eng.execute("INSERT INTO secrets VALUES ('api', 'tok_1')")
                .ok
        );
        assert!(eng
            .execute_batch(
                "INSERT INTO secrets VALUES ('db', 'pass_2'); INSERT INTO secrets VALUES ('jwt', 'key_3');"
            )
            .ok);

        // Verify WAL lines are encrypted with ENC2: (ChaCha20 + HMAC-SHA256)
        let wal_contents = fs::read_to_string(&wal_path).expect("read wal");
        assert!(!wal_contents.contains("CREATE TABLE"));
        assert!(!wal_contents.contains("tok_1"));
        assert!(!wal_contents.contains("pass_2"));
        let lines: Vec<&str> = wal_contents
            .lines()
            .filter(|l| !l.trim().is_empty())
            .collect();
        for line in &lines {
            assert!(
                line.starts_with("ENC2:"),
                "Expected ENC2 encrypted WAL line, got: {}",
                line
            );
        }

        // Delete one row and COMPACT; verify compacted WAL is also ENC2 encrypted
        assert!(eng.execute("DELETE FROM secrets WHERE id = 2").ok);
        assert!(eng.execute("COMPACT").ok);
        let compacted_wal = fs::read_to_string(&wal_path).expect("read compacted wal");
        assert!(!compacted_wal.contains("CREATE TABLE"));
        assert!(!compacted_wal.contains("tok_1"));
        for line in compacted_wal.lines().filter(|l| !l.trim().is_empty()) {
            assert!(
                line.starts_with("ENC2:"),
                "Expected ENC2 encrypted compacted WAL line, got: {}",
                line
            );
        }
    }

    // Reopen with correct key: should decrypt and preserve exact row IDs (1 and 3)
    {
        let eng2 = LunaEngine::open(&db_path).expect("reopen with key failed");
        let sel = eng2.execute("SELECT id, k, v FROM secrets ORDER BY id ASC");
        assert!(sel.ok);
        assert_eq!(
            sel.rows,
            vec![vec!["1", "api", "tok_1"], vec!["3", "jwt", "key_3"]]
        );
    }

    // Reopen with wrong key: should fail HMAC check
    std::env::set_var("LUNA_DB_KEY", "wrong_key");
    assert!(LunaEngine::open(&db_path).is_err());

    // Tamper with a single hex char in WAL and reopen with correct key: should fail HMAC check
    std::env::set_var("LUNA_DB_KEY", "super_secret_test_key_123");
    let mut tampered = fs::read_to_string(&wal_path).expect("read wal for tamper");
    let last_char = tampered.pop().unwrap_or('0');
    tampered.push(if last_char == 'a' { 'b' } else { 'a' });
    fs::write(&wal_path, tampered).expect("write tampered wal");
    assert!(LunaEngine::open(&db_path).is_err());

    // Reopen without key: should fail
    std::env::remove_var("LUNA_DB_KEY");
    assert!(LunaEngine::open(&db_path).is_err());

    let _ = fs::remove_file(&db_path);
    let _ = fs::remove_file(&wal_path);
}
