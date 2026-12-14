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

#[test]
fn test_compound_where_operators_like_and_in() {
    let tmp = TempDb::new("luna_test_compound_where");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");

    assert!(eng.execute("CREATE TABLE products (name, cat, price)").ok);
    assert!(
        eng.execute("INSERT INTO products VALUES ('apple', 'fruit', '10')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO products VALUES ('apricot', 'fruit', '25')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO products VALUES ('banana', 'fruit', '15')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO products VALUES ('carrot', 'veg', '8')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO products VALUES ('broccoli', 'veg', '30')")
            .ok
    );

    // AND + > + !=
    let r1 = eng.execute(
        "SELECT name FROM products WHERE cat = 'fruit' AND price > 10 AND name != 'banana' ORDER BY id ASC",
    );
    assert!(r1.ok);
    assert_eq!(r1.rows, vec![vec!["apricot"]]);

    // OR + <= + <>
    let r2 = eng.execute(
        "SELECT name FROM products WHERE price <= 8 OR (cat = 'veg' AND price <> 8) ORDER BY id ASC",
    );
    assert!(r2.ok);
    assert_eq!(r2.rows, vec![vec!["carrot"], vec!["broccoli"]]);

    // LIKE with % and _
    let r3 = eng.execute("SELECT name FROM products WHERE name LIKE 'ap%' ORDER BY id ASC");
    assert!(r3.ok);
    assert_eq!(r3.rows, vec![vec!["apple"], vec!["apricot"]]);

    let r4 = eng.execute("SELECT name FROM products WHERE name LIKE '_____' ORDER BY id ASC");
    assert!(r4.ok);
    assert_eq!(r4.rows, vec![vec!["apple"]]);

    // IN (...)
    let r5 = eng.execute("SELECT name FROM products WHERE id IN (1, 3, 5) ORDER BY id ASC");
    assert!(r5.ok);
    assert_eq!(
        r5.rows,
        vec![vec!["apple"], vec!["banana"], vec!["broccoli"]]
    );

    // Compound WHERE in UPDATE & DELETE
    assert!(
        eng.execute("UPDATE products SET price = '12' WHERE cat = 'fruit' AND price < 15")
            .ok
    );
    assert_eq!(
        eng.execute("SELECT price FROM products WHERE name = 'apple'")
            .rows[0][0],
        "12"
    );

    assert!(
        eng.execute("DELETE FROM products WHERE cat = 'veg' OR name IN ('banana')")
            .ok
    );
    let rem = eng.execute("SELECT name FROM products ORDER BY id ASC");
    assert_eq!(rem.rows, vec![vec!["apple"], vec!["apricot"]]);

    // Invalid WHERE clauses must fail
    assert!(!eng.execute("SELECT * FROM products WHERE ").ok);
    assert!(!eng.execute("SELECT * FROM products WHERE bogus_expr").ok);
    assert!(
        !eng.execute("SELECT * FROM products WHERE name = 'a' AND")
            .ok
    );
    assert!(!eng.execute("SELECT * FROM products WHERE id IN ()").ok);
}

#[test]
fn test_group_by_and_having() {
    let tmp = TempDb::new("luna_test_group_by");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");

    assert!(eng.execute("CREATE TABLE sales (region, amount)").ok);
    assert!(eng.execute("INSERT INTO sales VALUES ('east', '10')").ok);
    assert!(eng.execute("INSERT INTO sales VALUES ('east', '30')").ok);
    assert!(eng.execute("INSERT INTO sales VALUES ('west', '25')").ok);
    assert!(eng.execute("INSERT INTO sales VALUES ('north', '5')").ok);
    assert!(eng.execute("INSERT INTO sales VALUES ('north', '15')").ok);
    assert!(eng.execute("INSERT INTO sales VALUES ('north', '40')").ok);

    let g1 = eng.execute(
        "SELECT region, COUNT(*), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM sales GROUP BY region HAVING SUM(amount) >= 40 ORDER BY region ASC",
    );
    assert!(g1.ok, "GROUP BY failed: {}", g1.message);
    assert_eq!(
        g1.rows,
        vec![
            vec!["east", "2", "40", "20", "10", "30"],
            vec!["north", "3", "60", "20", "5", "40"],
        ]
    );

    let g2 = eng.execute(
        "SELECT region, COUNT(*) FROM sales WHERE amount >= 10 GROUP BY region HAVING COUNT(*) > 1 ORDER BY region ASC",
    );
    assert!(g2.ok);
    assert_eq!(g2.rows, vec![vec!["east", "2"], vec!["north", "2"]]);
}

#[test]
fn test_inner_and_left_join() {
    let tmp = TempDb::new("luna_test_join");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");

    assert!(eng.execute("CREATE TABLE users (name)").ok);
    assert!(eng.execute("INSERT INTO users VALUES ('Alice')").ok); // id=1
    assert!(eng.execute("INSERT INTO users VALUES ('Bob')").ok); // id=2
    assert!(eng.execute("INSERT INTO users VALUES ('Cara')").ok); // id=3

    assert!(eng.execute("CREATE TABLE orders (user_id, item, total)").ok);
    assert!(
        eng.execute("INSERT INTO orders VALUES ('1', 'Book', '20')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO orders VALUES ('1', 'Pen', '5')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO orders VALUES ('2', 'Laptop', '900')")
            .ok
    );

    let inner = eng.execute(
        "SELECT users.name, orders.item, orders.total FROM users INNER JOIN orders ON users.id = orders.user_id WHERE orders.total >= 20 ORDER BY orders.total ASC",
    );
    assert!(inner.ok, "INNER JOIN failed: {}", inner.message);
    assert_eq!(
        inner.rows,
        vec![vec!["Alice", "Book", "20"], vec!["Bob", "Laptop", "900"],]
    );

    let left = eng.execute(
        "SELECT users.name, orders.item FROM users LEFT JOIN orders ON users.id = orders.user_id ORDER BY users.id ASC",
    );
    assert!(left.ok, "LEFT JOIN failed: {}", left.message);
    assert_eq!(left.rows.len(), 4);
    assert_eq!(left.rows[3], vec!["Cara", ""]);
}

#[test]
fn test_transactions_begin_commit_rollback_and_alter_table() {
    let tmp = TempDb::new("luna_test_tx_alter");
    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(eng.execute("CREATE TABLE acct (owner, bal)").ok);
        assert!(eng.execute("INSERT INTO acct VALUES ('Alice', '100')").ok);

        // Rollback discards in-memory mutations and WAL buffer
        assert!(eng.execute("BEGIN TRANSACTION").ok);
        assert!(
            eng.execute("UPDATE acct SET bal = '999' WHERE owner = 'Alice'")
                .ok
        );
        assert!(eng.execute("INSERT INTO acct VALUES ('Bob', '50')").ok);
        assert!(eng.execute("ROLLBACK").ok);

        let after_rb = eng.execute("SELECT owner, bal FROM acct ORDER BY id ASC");
        assert_eq!(after_rb.rows, vec![vec!["Alice", "100"]]);

        // Commit persists mutations + ALTER TABLE ADD COLUMN
        assert!(eng.execute("BEGIN").ok);
        assert!(eng.execute("INSERT INTO acct VALUES ('Bob', '200')").ok);
        assert!(eng.execute("ALTER TABLE acct ADD COLUMN tier").ok);
        assert!(
            eng.execute("UPDATE acct SET tier = 'gold' WHERE owner = 'Bob'")
                .ok
        );
        assert!(eng.execute("COMMIT").ok);

        let after_commit = eng.execute("SELECT owner, bal, tier FROM acct ORDER BY id ASC");
        assert!(after_commit.ok);
        assert_eq!(
            after_commit.rows,
            vec![vec!["Alice", "100", ""], vec!["Bob", "200", "gold"]]
        );
    }

    // Reopen and verify WAL replay preserved committed transaction and ALTER TABLE
    let eng2 = LunaEngine::open(&tmp.db).expect("reopen failed");
    let res = eng2.execute("SELECT owner, bal, tier FROM acct ORDER BY id ASC");
    assert!(res.ok);
    assert_eq!(
        res.rows,
        vec![vec!["Alice", "100", ""], vec!["Bob", "200", "gold"]]
    );
}

#[test]
fn test_secondary_index_hnsw_vector_and_bm25_fts() {
    let tmp = TempDb::new("luna_test_indexes");
    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(eng.execute("CREATE TABLE docs (title, body, emb)").ok);
        assert!(
            eng.execute("INSERT INTO docs VALUES ('Rust', 'rust systems database engine', '[1.0, 0.0, 0.0]')")
                .ok
        );
        assert!(
            eng.execute(
                "INSERT INTO docs VALUES ('Python', 'python data science ml', '[0.0, 1.0, 0.0]')"
            )
            .ok
        );
        assert!(
            eng.execute("INSERT INTO docs VALUES ('SQLite', 'embedded sql database storage', '[0.8, 0.2, 0.0]')")
                .ok
        );

        // Secondary index
        assert!(eng.execute("CREATE INDEX idx_title ON docs (title)").ok);
        let s1 = eng.execute("SELECT id, title FROM docs WHERE title = 'Rust'");
        assert!(s1.ok);
        assert_eq!(s1.rows, vec![vec!["1", "Rust"]]);

        assert!(
            eng.execute("UPDATE docs SET title = 'RustLang' WHERE id = 1")
                .ok
        );
        assert!(eng
            .execute("SELECT id FROM docs WHERE title = 'Rust'")
            .rows
            .is_empty());
        assert_eq!(
            eng.execute("SELECT id FROM docs WHERE title = 'RustLang'")
                .rows,
            vec![vec!["1"]]
        );

        // HNSW Vector Index
        assert!(eng.execute("CREATE VECTOR INDEX idx_emb ON docs (emb)").ok);
        let vres = eng.execute("VECTOR_SEARCH(docs, '[0.95, 0.05, 0.0]', 2)");
        assert!(vres.ok, "VECTOR_SEARCH failed: {}", vres.message);
        assert_eq!(vres.rows.len(), 2);
        assert_eq!(vres.rows[0][0], "1");

        // BM25 FTS Index
        assert!(eng.execute("CREATE FTS INDEX idx_body ON docs (body)").ok);
        let fres = eng.execute("FULLTEXT_SEARCH(docs, 'rust database', 2)");
        assert!(fres.ok, "FULLTEXT_SEARCH failed: {}", fres.message);
        assert_eq!(fres.rows.len(), 2);
        assert_eq!(fres.rows[0][0], "1"); // 'RustLang' matches both 'rust' and 'database'
        assert_eq!(fres.rows[1][0], "3"); // 'SQLite' matches 'database'

        assert!(eng.execute("DROP INDEX idx_title").ok);
    }

    // Reopen and verify indexes replayed from WAL
    let eng2 = LunaEngine::open(&tmp.db).expect("reopen failed");
    let vres2 = eng2.execute("VECTOR_SEARCH(docs, '[0.0, 1.0, 0.0]', 1)");
    assert!(vres2.ok);
    assert_eq!(vres2.rows[0][0], "2");

    let fres2 = eng2.execute("FULLTEXT_SEARCH(docs, 'python ml', 1)");
    assert!(fres2.ok);
    assert_eq!(fres2.rows[0][0], "2");
}

#[test]
fn test_mvcc_time_travel_and_show_versions() {
    let tmp = TempDb::new("luna_test_mvcc");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");

    assert!(eng.execute("CREATE TABLE kv (k, v)").ok); // v1
    assert!(eng.execute("INSERT INTO kv VALUES ('a', '1')").ok); // v2
    assert!(eng.execute("INSERT INTO kv VALUES ('b', '2')").ok); // v3
    assert!(eng.execute("UPDATE kv SET v = '99' WHERE k = 'a'").ok); // v4
    assert!(eng.execute("DELETE FROM kv WHERE k = 'b'").ok); // v5

    let versions = eng.execute("SHOW VERSIONS");
    assert!(versions.ok);
    assert_eq!(versions.rows.len(), 5);

    let at_v2 = eng.execute("SELECT k, v FROM kv AS OF VERSION 2 ORDER BY id ASC");
    assert!(at_v2.ok, "AS OF VERSION 2 failed: {}", at_v2.message);
    assert_eq!(at_v2.rows, vec![vec!["a", "1"]]);

    let at_v3 = eng.execute("SELECT k, v FROM kv AS OF VERSION 3 ORDER BY id ASC");
    assert!(at_v3.ok);
    assert_eq!(at_v3.rows, vec![vec!["a", "1"], vec!["b", "2"]]);

    let at_v4 = eng.execute("SELECT k, v FROM kv AS OF VERSION 4 ORDER BY id ASC");
    assert!(at_v4.ok);
    assert_eq!(at_v4.rows, vec![vec!["a", "99"], vec!["b", "2"]]);

    let current = eng.execute("SELECT k, v FROM kv ORDER BY id ASC");
    assert_eq!(current.rows, vec![vec!["a", "99"]]);

    // Non-existent version must fail
    assert!(!eng.execute("SELECT * FROM kv AS OF VERSION 999").ok);
}
