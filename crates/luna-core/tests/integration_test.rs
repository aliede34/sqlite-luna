use luna_core::LunaEngine;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDb {
    db: PathBuf,
    wal: PathBuf,
    extra: Vec<PathBuf>,
}

impl TempDb {
    fn new(prefix: &str) -> Self {
        let n = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let db = std::env::temp_dir().join(format!("{}_{}_{}.db", prefix, pid, n));
        let wal = PathBuf::from(format!("{}.wal", db.display()));
        let _ = fs::remove_file(&db);
        let _ = fs::remove_file(&wal);
        Self {
            db,
            wal,
            extra: Vec::new(),
        }
    }

    fn extra_path(&mut self, suffix: &str) -> PathBuf {
        let p = PathBuf::from(format!("{}.{}", self.db.display(), suffix));
        let _ = fs::remove_file(&p);
        self.extra.push(p.clone());
        p
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.db);
        let _ = fs::remove_file(&self.wal);
        for p in &self.extra {
            let _ = fs::remove_file(p);
        }
    }
}

#[test]
fn test_crud_json_batch_compact_backup_and_vector() {
    let mut tmp = TempDb::new("luna_test_crud");
    let bak_path = tmp.extra_path("bak");

    let eng = LunaEngine::open(&tmp.db).expect("open failed");

    assert!(eng.execute("CREATE TABLE users (name, role)").ok);
    assert!(eng.execute("INSERT INTO users VALUES ('Ali', 'Admin')").ok);
    assert!(eng.execute("INSERT INTO users VALUES ('Veli', 'User')").ok);

    let sel = eng.execute("SELECT * FROM users");
    assert!(sel.ok);
    assert_eq!(sel.rows.len(), 2);

    assert!(
        eng.execute("UPDATE users SET role = 'Owner' WHERE id = 1")
            .ok
    );
    assert!(eng.execute("DELETE FROM users WHERE id = 2").ok);

    // JSON ->>
    assert!(eng.execute("CREATE TABLE docs (data)").ok);
    assert!(
        eng.execute("INSERT INTO docs VALUES ('{\"type\":\"DB\"}')")
            .ok
    );
    let jres = eng.execute("SELECT * FROM docs WHERE data->>'type' = 'DB'");
    assert!(jres.ok);
    assert_eq!(jres.rows.len(), 1);

    // Batch
    let bres = eng
        .execute_batch("INSERT INTO users VALUES ('A', 'B'); INSERT INTO users VALUES ('C', 'D');");
    assert!(bres.ok);

    // Vector search
    assert!(eng.execute("CREATE TABLE vecs (label, emb)").ok);
    assert!(
        eng.execute("INSERT INTO vecs VALUES ('cat', '[1.0, 0.0, 0.0]')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO vecs VALUES ('dog', '[0.0, 1.0, 0.0]')")
            .ok
    );
    let vres = eng.execute("VECTOR_SEARCH(vecs, '[0.9, 0.1, 0.0]', 1)");
    assert!(vres.ok);
    assert!(!vres.rows.is_empty());

    // Compact & Backup
    assert!(eng.execute("COMPACT").ok);
    assert!(eng.execute(&format!("BACKUP '{}'", bak_path.display())).ok);
    assert!(fs::metadata(&bak_path).is_ok());
}

#[test]
fn test_update_delete_where_and_invalid_where_safety() {
    let tmp = TempDb::new("luna_test_where");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");

    assert!(eng.execute("CREATE TABLE items (name, category)").ok);
    assert!(
        eng.execute("INSERT INTO items VALUES ('apple', 'fruit')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO items VALUES ('banana', 'fruit')")
            .ok
    );
    assert!(eng.execute("INSERT INTO items VALUES ('carrot', 'veg')").ok);

    // Invalid WHERE must fail and NOT wipe or update all rows!
    let bad_del = eng.execute("DELETE FROM items WHERE unknown_col = 'fruit'");
    assert!(!bad_del.ok);
    let bad_del2 = eng.execute("DELETE FROM items WHERE bogus_syntax");
    assert!(!bad_del2.ok);
    let bad_upd = eng.execute("UPDATE items SET name = 'hacked' WHERE unknown_col = 'fruit'");
    assert!(!bad_upd.ok);
    let bad_upd2 = eng.execute("UPDATE items SET name = 'hacked' WHERE id = 'not_a_number'");
    assert!(!bad_upd2.ok);

    assert_eq!(eng.execute("SELECT COUNT(*) FROM items").rows[0][0], "3");

    // Valid WHERE col = val
    let upd_col = eng.execute("UPDATE items SET category = 'produce' WHERE name = 'carrot'");
    assert!(upd_col.ok);
    assert_eq!(
        eng.execute("SELECT category FROM items WHERE id = 3").rows[0][0],
        "produce"
    );

    let del_col = eng.execute("DELETE FROM items WHERE category = 'fruit'");
    assert!(del_col.ok);
    let remaining = eng.execute("SELECT * FROM items");
    assert_eq!(remaining.rows.len(), 1);
    assert_eq!(remaining.rows[0][0], "3");
    assert_eq!(remaining.rows[0][1], "carrot");
}

#[test]
fn test_compact_preserves_exact_row_ids() {
    let tmp = TempDb::new("luna_test_compact_ids");
    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(eng.execute("CREATE TABLE t (v)").ok);
        assert!(eng.execute("INSERT INTO t VALUES ('one')").ok); // id=1
        assert!(eng.execute("INSERT INTO t VALUES ('two')").ok); // id=2
        assert!(eng.execute("INSERT INTO t VALUES ('three')").ok); // id=3
        assert!(eng.execute("DELETE FROM t WHERE id = 1").ok);
        assert!(eng.execute("DELETE FROM t WHERE id = 2").ok);
        assert!(eng.execute("COMPACT").ok);
    }

    // Reopen and verify id=3 is preserved and next insert gets id=4
    let eng2 = LunaEngine::open(&tmp.db).expect("reopen failed");
    let sel = eng2.execute("SELECT * FROM t");
    assert!(sel.ok);
    assert_eq!(sel.rows.len(), 1);
    assert_eq!(sel.rows[0], vec!["3", "three"]);

    assert!(eng2.execute("INSERT INTO t VALUES ('four')").ok);
    let sel2 = eng2.execute("SELECT id, v FROM t ORDER BY id ASC");
    assert!(sel2.ok);
    assert_eq!(sel2.rows, vec![vec!["3", "three"], vec!["4", "four"]]);
}

#[test]
fn test_sql_enhancements_insert_select_agg_order_limit_offset_batch() {
    let tmp = TempDb::new("luna_test_sql_enh");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");

    assert!(eng.execute("CREATE TABLE scores (player, team, pts)").ok);

    // INSERT INTO tbl (cols) VALUES (...)
    assert!(
        eng.execute("INSERT INTO scores (player, pts) VALUES ('Alice', '10')")
            .ok
    );
    // Validation: mismatched column count
    assert!(
        !eng.execute("INSERT INTO scores (player, pts) VALUES ('Bad')")
            .ok
    );

    // Quote-aware execute_batch with semicolons inside strings and JSON
    let batch = eng.execute_batch(
        "INSERT INTO scores VALUES ('Bob; Jr', 'red', '25');
         INSERT INTO scores VALUES ('Cara', 'red', '15');
         INSERT INTO scores VALUES ('Dan', 'blue', '30');",
    );
    assert!(batch.ok);
    // Batch execution should be recorded in history
    assert!(!eng.get_history().is_empty());

    // Column projection + WHERE col = val + ORDER BY + LIMIT + OFFSET
    let proj = eng.execute(
        "SELECT player, pts FROM scores WHERE team = 'red' ORDER BY pts DESC LIMIT 1 OFFSET 1",
    );
    assert!(proj.ok);
    assert_eq!(proj.columns, vec!["player", "pts"]);
    assert_eq!(proj.rows, vec![vec!["Cara", "15"]]);

    // Aggregations with and without WHERE
    assert_eq!(
        eng.execute("SELECT COUNT(*) FROM scores WHERE team = 'red'")
            .rows[0][0],
        "2"
    );
    assert_eq!(eng.execute("SELECT SUM(pts) FROM scores").rows[0][0], "80");
    assert_eq!(eng.execute("SELECT AVG(pts) FROM scores").rows[0][0], "20");
    assert_eq!(eng.execute("SELECT MIN(pts) FROM scores").rows[0][0], "10");
    assert_eq!(eng.execute("SELECT MAX(pts) FROM scores").rows[0][0], "30");
    assert_eq!(
        eng.execute("SELECT SUM(pts) FROM scores WHERE team = 'red'")
            .rows[0][0],
        "40"
    );
}

#[test]
fn test_wal_crc32_corruption_detection() {
    let tmp = TempDb::new("crc32");
    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(eng.execute("CREATE TABLE items (name)").ok);
        assert!(eng.execute("INSERT INTO items VALUES ('ok_item')").ok);
    }

    let wal = fs::read_to_string(&tmp.wal).expect("read wal");
    assert!(wal.lines().all(|l| l.starts_with("CHK:")));

    // Corrupt a character in the SQL payload while keeping the same CRC32 header
    let corrupted = wal.replacen("ok_item", "bad_itm", 1);
    fs::write(&tmp.wal, corrupted).expect("write corrupted wal");

    let err = LunaEngine::open(&tmp.db)
        .err()
        .expect("must fail on CRC mismatch");
    assert!(
        err.contains("checksum mismatch"),
        "Unexpected error: {}",
        err
    );
}

#[test]
fn test_exclusive_db_lock_and_drop_release() {
    let tmp = TempDb::new("lock");
    let lock_path = PathBuf::from(format!("{}.lock", tmp.db.display()));
    {
        let eng1 = LunaEngine::open(&tmp.db).expect("first open failed");
        assert!(lock_path.exists());
        // Second concurrent open on the same DB must fail
        let second = LunaEngine::open(&tmp.db);
        assert!(second.is_err());
        drop(eng1);
    }
    // After Drop, lock file is removed and reopening succeeds
    assert!(!lock_path.exists());
    let _eng2 = LunaEngine::open(&tmp.db).expect("reopen after drop failed");
    let _ = fs::remove_file(&lock_path);
}

#[cfg(unix)]
#[test]
fn test_restrictive_0600_permissions_on_wal_and_backup() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDb::new("perms");
    let bak_path = PathBuf::from(format!("{}.bak", tmp.db.display()));
    let _ = fs::remove_file(&bak_path);
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE priv (secret)").ok);
    assert!(eng.execute("INSERT INTO priv VALUES ('hidden')").ok);
    assert!(eng.execute(&format!("BACKUP '{}'", bak_path.display())).ok);

    let wal_mode = fs::metadata(&tmp.wal)
        .expect("wal metadata")
        .permissions()
        .mode()
        & 0o777;
    let bak_mode = fs::metadata(&bak_path)
        .expect("bak metadata")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(wal_mode, 0o600);
    assert_eq!(bak_mode, 0o600);
    let _ = fs::remove_file(&bak_path);
}
