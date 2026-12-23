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
fn test_savepoints_rollback_nested_changes_and_persist_release() {
    let tmp = TempDb::new("luna_test_savepoints");
    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(eng.execute("CREATE TABLE items (name, value)").ok);
        assert!(eng.execute("INSERT INTO items VALUES ('base', '1')").ok);
        assert!(eng.execute("BEGIN").ok);
        assert!(eng.execute("INSERT INTO items VALUES ('before', '2')").ok);
        assert!(eng.execute("SAVEPOINT outer").ok);
        assert!(
            eng.execute("UPDATE items SET value = 'changed' WHERE name = 'base'")
                .ok
        );
        assert!(eng.execute("SAVEPOINT inner").ok);
        assert!(eng.execute("INSERT INTO items VALUES ('discard', '3')").ok);

        assert!(eng.execute("ROLLBACK TO SAVEPOINT OUTER").ok);
        let rolled_back = eng.execute("SELECT name, value FROM items ORDER BY id ASC");
        assert_eq!(
            rolled_back.rows,
            vec![vec!["base", "1"], vec!["before", "2"],]
        );
        assert!(!eng.execute("ROLLBACK TO inner").ok);

        assert!(eng.execute("INSERT INTO items VALUES ('after', '4')").ok);
        assert!(eng.execute("RELEASE outer").ok);
        assert!(eng.execute("COMMIT").ok);
    }

    let reopened = LunaEngine::open(&tmp.db).expect("reopen failed");
    let persisted = reopened.execute("SELECT name, value FROM items ORDER BY id ASC");
    assert!(persisted.ok);
    assert_eq!(
        persisted.rows,
        vec![vec!["base", "1"], vec!["before", "2"], vec!["after", "4"],]
    );
}

#[test]
fn test_savepoint_implicit_transaction_duplicate_names_and_session_ownership() {
    let tmp = TempDb::new("luna_test_savepoint_implicit");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE items (name)").ok);

    assert!(eng.execute("SAVEPOINT work").ok);
    assert!(eng.execute("INSERT INTO items VALUES ('discard')").ok);
    assert!(eng.execute("ROLLBACK TO work").ok);
    assert!(eng.execute("INSERT INTO items VALUES ('keep')").ok);
    assert!(eng.execute("RELEASE SAVEPOINT work").ok);
    assert_eq!(
        eng.execute("SELECT name FROM items").rows,
        vec![vec!["keep"]]
    );

    let batch = eng.execute_batch(
        "SAVEPOINT batch; INSERT INTO items VALUES ('discard'); ROLLBACK TO batch; INSERT INTO items VALUES ('batch-keep'); RELEASE batch",
    );
    assert!(batch.ok, "savepoint batch failed: {}", batch.message);
    assert_eq!(
        eng.execute("SELECT name FROM items ORDER BY id ASC").rows,
        vec![vec!["keep"], vec!["batch-keep"]]
    );

    assert!(eng.execute_in_session("SAVEPOINT owner", 101).ok);
    assert!(!eng.execute_in_session("SAVEPOINT other", 202).ok);
    assert!(eng.execute_in_session("RELEASE owner", 101).ok);

    assert!(eng.execute("BEGIN").ok);
    assert!(eng.execute("SAVEPOINT duplicate").ok);
    assert!(eng.execute("INSERT INTO items VALUES ('outer')").ok);
    assert!(eng.execute("SAVEPOINT DUPLICATE").ok);
    assert!(eng.execute("INSERT INTO items VALUES ('inner')").ok);
    assert!(eng.execute("ROLLBACK TO duplicate").ok);
    assert!(eng.execute("RELEASE duplicate").ok);
    assert_eq!(eng.execute("SELECT name FROM items").rows.len(), 3);
    assert!(eng.execute("ROLLBACK TO duplicate").ok);
    assert_eq!(
        eng.execute("SELECT name FROM items ORDER BY id ASC").rows,
        vec![vec!["keep"], vec!["batch-keep"]]
    );
    assert!(eng.execute("ROLLBACK").ok);
    drop(eng);

    let reopened = LunaEngine::open(&tmp.db).expect("reopen failed");
    assert_eq!(
        reopened
            .execute("SELECT name FROM items ORDER BY id ASC")
            .rows,
        vec![vec!["keep"], vec!["batch-keep"]]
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

#[test]
fn test_cow_mvcc_multi_table_isolation() {
    let tmp = TempDb::new("luna_test_cow_mvcc");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");

    assert!(eng.execute("CREATE TABLE t1 (v)").ok); // v1
    assert!(eng.execute("CREATE TABLE t2 (v)").ok); // v2
    assert!(eng.execute("INSERT INTO t2 VALUES ('static')").ok); // v3
    assert!(eng.execute("INSERT INTO t1 VALUES ('a')").ok); // v4
    assert!(eng.execute("UPDATE t1 SET v = 'b' WHERE id = 1").ok); // v5

    assert_eq!(
        eng.execute("SELECT v FROM t1 AS OF VERSION 4").rows,
        vec![vec!["a"]]
    );
    assert_eq!(
        eng.execute("SELECT v FROM t1 AS OF VERSION 5").rows,
        vec![vec!["b"]]
    );
    assert_eq!(
        eng.execute("SELECT v FROM t2 AS OF VERSION 5").rows,
        vec![vec!["static"]]
    );
}

#[test]
fn test_memory_quota_limit() {
    struct EnvReset(&'static str);
    impl Drop for EnvReset {
        fn drop(&mut self) {
            std::env::remove_var(self.0);
        }
    }

    let tmp = TempDb::new("luna_test_mem_quota");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE big (payload)").ok);

    std::env::set_var("LUNA_MAX_MEMORY_MB", "1");
    let _guard = EnvReset("LUNA_MAX_MEMORY_MB");

    let chunk = "x".repeat(16 * 1024);
    let mut hit_quota = false;
    for _ in 0..128 {
        let res = eng.execute(&format!("INSERT INTO big VALUES ('{}')", chunk));
        if !res.ok {
            assert!(
                res.message.contains("Memory quota exceeded"),
                "Unexpected error: {}",
                res.message
            );
            hit_quota = true;
            break;
        }
    }
    assert!(
        hit_quota,
        "Expected LUNA_MAX_MEMORY_MB quota to be enforced"
    );
}

#[test]
fn test_explain_and_explain_analyze() {
    let tmp = TempDb::new("luna_test_explain");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");

    assert!(eng.execute("CREATE TABLE users (name, dept, emb)").ok);
    assert!(eng.execute("CREATE TABLE depts (code, title)").ok);
    assert!(
        eng.execute("INSERT INTO users VALUES ('Alice', 'eng', '[1.0, 0.0]')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO users VALUES ('Bob', 'eng', '[0.0, 1.0]')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO depts VALUES ('eng', 'Engineering')")
            .ok
    );

    let stats_before = eng.stats();
    let e_seq = eng.execute("EXPLAIN SELECT * FROM users WHERE name = 'Alice'");
    assert!(e_seq.ok);
    assert!(e_seq
        .rows
        .iter()
        .any(|r| r[0].contains("Seq Scan on users")));
    let stats_after = eng.stats();
    assert_eq!(stats_before.oltp_queries, stats_after.oltp_queries);
    assert_eq!(stats_before.olap_queries, stats_after.olap_queries);

    assert!(eng.execute("CREATE INDEX idx_uname ON users (name)").ok);
    let e_idx = eng.execute("EXPLAIN SELECT * FROM users WHERE name = 'Alice'");
    assert!(e_idx.ok);
    assert!(e_idx
        .rows
        .iter()
        .any(|r| r[0].contains("Index Scan on users (name)")));

    let e_join = eng.execute(
        "EXPLAIN SELECT users.name, depts.title FROM users JOIN depts ON users.dept = depts.code",
    );
    assert!(e_join.ok);
    assert!(e_join
        .rows
        .iter()
        .any(|r| r[0].contains("Hash Join users JOIN depts")));

    let e_grp = eng.execute("EXPLAIN SELECT dept, COUNT(*) FROM users GROUP BY dept");
    assert!(e_grp.ok);
    assert!(e_grp.rows.iter().any(|r| r[0].contains("GroupAggregate")));

    assert!(
        eng.execute("CREATE VECTOR INDEX idx_uemb ON users (emb)")
            .ok
    );
    let e_vec = eng.execute("EXPLAIN VECTOR_SEARCH(users, '[1.0, 0.0]', 1)");
    assert!(e_vec.ok);
    assert!(e_vec.rows[0][0].contains("HNSW Vector Search"));

    let e_fts = eng.execute("EXPLAIN FULLTEXT_SEARCH(users, 'Alice', 1)");
    assert!(e_fts.ok);
    assert!(e_fts.rows[0][0].contains("BM25 FTS Search"));

    let ea = eng.execute("EXPLAIN ANALYZE SELECT * FROM users WHERE name = 'Alice'");
    assert!(ea.ok);
    assert_eq!(ea.columns, vec!["plan", "actual_rows", "elapsed_us"]);
    assert_eq!(ea.rows[0][1], "1");
}

#[test]
fn test_constraints_and_upsert() {
    let tmp = TempDb::new("luna_test_constraints");
    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(
            eng.execute("CREATE TABLE depts (code TEXT PRIMARY KEY, title NOT NULL)")
                .ok
        );
        assert!(
            eng.execute("INSERT INTO depts VALUES ('eng', 'Engineering')")
                .ok
        );

        // NOT NULL & PRIMARY KEY enforcement
        assert!(!eng.execute("INSERT INTO depts VALUES ('', 'Sales')").ok);
        assert!(!eng.execute("INSERT INTO depts VALUES ('sales', '')").ok);
        assert!(!eng.execute("INSERT INTO depts VALUES ('eng', 'Dup')").ok);

        // UNIQUE & FOREIGN KEY enforcement
        assert!(
            eng.execute(
                "CREATE TABLE staff (uid TEXT PRIMARY KEY, email TEXT UNIQUE NOT NULL, dept_code, FOREIGN KEY (dept_code) REFERENCES depts(code))"
            )
            .ok
        );
        assert!(
            eng.execute("INSERT INTO staff VALUES ('u1', 'a@x.com', 'eng')")
                .ok
        );
        // Duplicate UNIQUE email rejected
        assert!(
            !eng.execute("INSERT INTO staff VALUES ('u2', 'a@x.com', 'eng')")
                .ok
        );
        // Invalid FOREIGN KEY rejected
        assert!(
            !eng.execute("INSERT INTO staff VALUES ('u2', 'b@x.com', 'missing')")
                .ok
        );
        // UPDATE violating UNIQUE or FK rejected
        assert!(
            eng.execute("INSERT INTO staff VALUES ('u2', 'b@x.com', 'eng')")
                .ok
        );
        assert!(
            !eng.execute("UPDATE staff SET email = 'a@x.com' WHERE uid = 'u2'")
                .ok
        );
        assert!(
            !eng.execute("UPDATE staff SET dept_code = 'bad' WHERE uid = 'u2'")
                .ok
        );

        // ON CONFLICT DO UPDATE
        let ups = eng.execute(
            "INSERT INTO staff VALUES ('u1', 'a@x.com', 'eng') ON CONFLICT (uid) DO UPDATE SET email = 'a_new@x.com'",
        );
        assert!(ups.ok, "UPSERT failed: {}", ups.message);
        let sel = eng.execute("SELECT email FROM staff WHERE uid = 'u1'");
        assert_eq!(sel.rows, vec![vec!["a_new@x.com"]]);

        assert!(eng.execute("COMPACT").ok);
    }

    // Reopen after COMPACT and verify constraints persisted
    let eng2 = LunaEngine::open(&tmp.db).expect("reopen failed");
    assert!(
        !eng2
            .execute("INSERT INTO staff VALUES ('u3', 'a_new@x.com', 'eng')")
            .ok
    );
}

#[test]
fn test_subqueries_and_views() {
    let tmp = TempDb::new("luna_test_subq_views");
    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(eng.execute("CREATE TABLE depts (code, active)").ok);
        assert!(eng.execute("INSERT INTO depts VALUES ('eng', '1')").ok);
        assert!(eng.execute("INSERT INTO depts VALUES ('hr', '0')").ok);

        assert!(eng.execute("CREATE TABLE emp (name, dept, status)").ok);
        assert!(
            eng.execute("INSERT INTO emp VALUES ('Alice', 'eng', 'ok')")
                .ok
        );
        assert!(eng.execute("INSERT INTO emp VALUES ('Bob', 'hr', 'ok')").ok);
        assert!(
            eng.execute("INSERT INTO emp VALUES ('Cara', 'eng', 'ok')")
                .ok
        );

        // SELECT with IN (SELECT ...)
        let s = eng.execute(
            "SELECT name FROM emp WHERE dept IN (SELECT code FROM depts WHERE active = '1') ORDER BY name ASC",
        );
        assert!(s.ok, "Subquery SELECT failed: {}", s.message);
        assert_eq!(s.rows, vec![vec!["Alice"], vec!["Cara"]]);

        // UPDATE with IN (SELECT ...)
        let u = eng.execute(
            "UPDATE emp SET status = 'inactive' WHERE dept IN (SELECT code FROM depts WHERE active = '0')",
        );
        assert!(u.ok, "Subquery UPDATE failed: {}", u.message);
        assert_eq!(
            eng.execute("SELECT status FROM emp WHERE name = 'Bob'")
                .rows,
            vec![vec!["inactive"]]
        );

        // CREATE VIEW & SELECT FROM view
        assert!(
            eng.execute("CREATE VIEW active_emp AS SELECT name, dept FROM emp WHERE status = 'ok'")
                .ok
        );
        let v_all = eng.execute("SELECT * FROM active_emp ORDER BY name ASC");
        assert!(v_all.ok, "SELECT FROM view failed: {}", v_all.message);
        assert_eq!(v_all.columns, vec!["name", "dept"]);
        assert_eq!(v_all.rows, vec![vec!["Alice", "eng"], vec!["Cara", "eng"]]);

        // DELETE with IN (SELECT ...)
        let d = eng
            .execute("DELETE FROM emp WHERE dept IN (SELECT code FROM depts WHERE active = '0')");
        assert!(d.ok);
        assert_eq!(eng.execute("SELECT COUNT(*) FROM emp").rows[0][0], "2");
    }

    // Reopen and verify view persisted in WAL, then DROP VIEW
    let eng2 = LunaEngine::open(&tmp.db).expect("reopen failed");
    let v_persisted = eng2.execute("SELECT name FROM active_emp LIMIT 1");
    assert!(v_persisted.ok);
    assert_eq!(v_persisted.rows.len(), 1);
    assert!(eng2.execute("DROP VIEW active_emp").ok);
    assert!(!eng2.execute("SELECT * FROM active_emp").ok);
}

#[test]
fn test_group_commit_mode() {
    struct EnvReset(&'static str);
    impl Drop for EnvReset {
        fn drop(&mut self) {
            std::env::remove_var(self.0);
        }
    }

    let tmp = TempDb::new("luna_test_group_commit");
    std::env::set_var("LUNA_GROUP_COMMIT_MS", "50");
    let _guard = EnvReset("LUNA_GROUP_COMMIT_MS");

    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(eng.execute("CREATE TABLE gc (v)").ok);
        for i in 0..10 {
            assert!(eng.execute(&format!("INSERT INTO gc VALUES ('{}')", i)).ok);
        }
    }

    let eng2 = LunaEngine::open(&tmp.db).expect("reopen failed");
    assert_eq!(eng2.execute("SELECT COUNT(*) FROM gc").rows[0][0], "10");
}

#[test]
fn test_checkpoint_pager_snapshot_and_stats() {
    let tmp = TempDb::new("luna_test_checkpoint_pager");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE items (name, qty)").ok);
    for i in 0..25 {
        assert!(
            eng.execute(&format!("INSERT INTO items VALUES ('item_{}', '{}')", i, i))
                .ok
        );
    }
    let cp = eng.execute("CHECKPOINT");
    assert!(cp.ok, "CHECKPOINT failed: {}", cp.message);
    assert!(cp.message.contains("4KB pages checkpointed"));

    let stats = eng.execute("SHOW PAGER STATS");
    assert!(stats.ok);
    assert_eq!(stats.rows[0][1], "true");
    assert_eq!(stats.rows[0][2], "4096");
    let pages: u64 = stats.rows[0][3].parse().unwrap_or(0);
    assert!(pages >= 1, "expected at least 1 4KB page");
}

#[test]
fn test_where_between_and_is_null() {
    let tmp = TempDb::new("luna_test_between_null");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE users (name, email)").ok);
    assert!(
        eng.execute("INSERT INTO users VALUES ('Ali', 'ali@x.com')")
            .ok
    );
    assert!(eng.execute("INSERT INTO users VALUES ('Veli', '')").ok);
    assert!(eng.execute("INSERT INTO users VALUES ('Ayse', 'NULL')").ok);
    assert!(
        eng.execute("INSERT INTO users VALUES ('Can', 'can@x.com')")
            .ok
    );

    let bt = eng.execute("SELECT name FROM users WHERE id BETWEEN 2 AND 3");
    assert!(bt.ok, "BETWEEN failed: {}", bt.message);
    assert_eq!(bt.rows.len(), 2);

    let nulls = eng.execute("SELECT name FROM users WHERE email IS NULL");
    assert!(nulls.ok, "IS NULL failed: {}", nulls.message);
    assert_eq!(nulls.rows.len(), 2);

    let not_nulls = eng.execute("SELECT name FROM users WHERE email IS NOT NULL");
    assert!(not_nulls.ok, "IS NOT NULL failed: {}", not_nulls.message);
    assert_eq!(not_nulls.rows.len(), 2);
}

#[test]
fn test_alter_table_rename_and_drop_column() {
    let tmp = TempDb::new("luna_test_alter_rename_drop");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE t (a, b, c)").ok);
    assert!(eng.execute("INSERT INTO t VALUES ('1', '2', '3')").ok);

    let ren = eng.execute("ALTER TABLE t RENAME COLUMN b TO beta");
    assert!(ren.ok, "RENAME COLUMN failed: {}", ren.message);

    let sel1 = eng.execute("SELECT beta FROM t");
    assert!(sel1.ok, "SELECT renamed col failed: {}", sel1.message);
    assert_eq!(sel1.rows[0][0], "2");

    let drp = eng.execute("ALTER TABLE t DROP COLUMN c");
    assert!(drp.ok, "DROP COLUMN failed: {}", drp.message);

    let sel2 = eng.execute("SELECT * FROM t");
    assert!(sel2.ok);
    assert_eq!(sel2.columns, vec!["id", "a", "beta"]);
    assert_eq!(sel2.rows[0], vec!["1", "1", "2"]);
}

#[test]
fn test_batch_persists_successful_prefix_on_later_error() {
    let tmp = TempDb::new("luna_test_batch_prefix_persist");
    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(eng.execute("CREATE TABLE items (name)").ok);
        let res = eng.execute_batch(
            "INSERT INTO items VALUES ('ok_row');\nINSERT INTO nonexistent_table VALUES ('boom');",
        );
        assert!(!res.ok, "expected second statement to fail");
        assert_eq!(eng.execute("SELECT COUNT(*) FROM items").rows[0][0], "1");
    }
    let eng2 = LunaEngine::open(&tmp.db).expect("reopen failed");
    assert_eq!(
        eng2.execute("SELECT COUNT(*) FROM items").rows[0][0],
        "1",
        "successful batch prefix must be persisted to WAL across reopen"
    );
}

#[test]
fn test_reject_malicious_xss_table_identifier() {
    let tmp = TempDb::new("luna_test_xss_ident");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    let bad = eng.execute("CREATE TABLE bad');alert(1);// (x)");
    assert!(!bad.ok, "malicious table identifier must be rejected");
    let bad2 = eng.execute("CREATE TABLE <script> (x)");
    assert!(!bad2.ok, "HTML tag table identifier must be rejected");
    assert!(eng.execute("CREATE TABLE safe_table_1 (x)").ok);
}

#[test]
fn test_transaction_isolated_per_session_thread() {
    let tmp = TempDb::new("luna_test_tx_isolation");
    let eng = std::sync::Arc::new(LunaEngine::open(&tmp.db).expect("open failed"));
    assert!(eng.execute("CREATE TABLE acc (val)").ok);
    assert!(eng.execute("INSERT INTO acc VALUES ('init')").ok);
    assert!(eng.execute("BEGIN").ok);
    assert!(eng.execute("INSERT INTO acc VALUES ('in_tx')").ok);

    let eng2 = std::sync::Arc::clone(&eng);
    let handle = std::thread::spawn(move || {
        let r_rb = eng2.execute("ROLLBACK");
        assert!(
            !r_rb.ok,
            "other thread must not rollback another session's tx"
        );
        let r_cm = eng2.execute("COMMIT");
        assert!(
            !r_cm.ok,
            "other thread must not commit another session's tx"
        );
    });
    handle.join().unwrap();

    // Owner thread can still commit cleanly
    assert!(eng.execute("COMMIT").ok);
    assert_eq!(eng.execute("SELECT COUNT(*) FROM acc").rows[0][0], "2");
}

#[test]
fn test_chunked_rows_multi_chunk_and_verify_pager() {
    let tmp = TempDb::new("luna_test_chunked_pager");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE big (val, grp)").ok);
    let mut batch = String::new();
    for i in 0..2200 {
        batch.push_str(&format!(
            "INSERT INTO big VALUES ('v{}', 'g{}');\n",
            i,
            i % 5
        ));
    }
    let res = eng.execute_batch(&batch);
    assert!(res.ok, "batch insert failed: {}", res.message);
    assert_eq!(eng.execute("SELECT COUNT(*) FROM big").rows[0][0], "2200");
    assert!(
        eng.execute("UPDATE big SET val = 'updated' WHERE id = 1500")
            .ok
    );
    assert_eq!(
        eng.execute("SELECT val FROM big WHERE id = 1500").rows[0][0],
        "updated"
    );
    assert!(eng.execute("DELETE FROM big WHERE id = 1500").ok);
    assert_eq!(eng.execute("SELECT COUNT(*) FROM big").rows[0][0], "2199");

    assert!(eng.execute("CHECKPOINT").ok);
    let vp = eng.execute("VERIFY PAGER");
    assert!(vp.ok, "VERIFY PAGER failed: {}", vp.message);
    assert_eq!(vp.rows[0][2], "OK");
}

#[test]
fn test_distinct_union_and_with_cte() {
    let tmp = TempDb::new("luna_test_distinct_union_cte");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE a (name, role)").ok);
    assert!(eng.execute("CREATE TABLE b (name, role)").ok);
    assert!(eng.execute("INSERT INTO a VALUES ('Ali', 'admin')").ok);
    assert!(eng.execute("INSERT INTO a VALUES ('Veli', 'admin')").ok);
    assert!(eng.execute("INSERT INTO a VALUES ('Ayse', 'user')").ok);
    assert!(eng.execute("INSERT INTO b VALUES ('Ali', 'admin')").ok);
    assert!(eng.execute("INSERT INTO b VALUES ('Can', 'user')").ok);

    let dist = eng.execute("SELECT DISTINCT role FROM a");
    assert!(dist.ok, "DISTINCT failed: {}", dist.message);
    assert_eq!(dist.rows.len(), 2);

    let u = eng.execute("SELECT name FROM a UNION SELECT name FROM b");
    assert!(u.ok, "UNION failed: {}", u.message);
    assert_eq!(u.rows.len(), 4);

    let ua = eng.execute("SELECT name FROM a UNION ALL SELECT name FROM b");
    assert!(ua.ok, "UNION ALL failed: {}", ua.message);
    assert_eq!(ua.rows.len(), 5);

    let cte = eng
        .execute("WITH admins AS (SELECT name FROM a WHERE role = 'admin') SELECT * FROM admins");
    assert!(cte.ok, "WITH CTE failed: {}", cte.message);
    assert_eq!(cte.rows.len(), 2);
}

#[test]
fn test_fast_paths_count_id_range_and_limit_offset_desc() {
    let tmp = TempDb::new("luna_test_fast_paths");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE fp (val)").ok);

    let mut batch = String::new();
    for i in 1..=1500 {
        batch.push_str(&format!("INSERT INTO fp VALUES ('row_{}');\n", i));
    }
    assert!(eng.execute_batch(&batch).ok);

    // O(1) COUNT(*) fast path
    let cnt = eng.execute("SELECT COUNT(*) FROM fp");
    assert!(cnt.ok, "COUNT(*) failed: {}", cnt.message);
    assert_eq!(cnt.rows, vec![vec!["1500"]]);

    // ID range scan crossing the 1024-row ChunkedRows boundary
    let rng = eng.execute("SELECT id FROM fp WHERE id BETWEEN 1020 AND 1030 ORDER BY id ASC");
    assert!(rng.ok, "BETWEEN id range failed: {}", rng.message);
    let expected_rng: Vec<Vec<String>> = (1020..=1030).map(|i| vec![i.to_string()]).collect();
    assert_eq!(rng.rows, expected_rng);

    // Compound ID bounds + DESC ordering
    let rng_desc = eng.execute("SELECT id FROM fp WHERE id >= 1495 AND id < 1500 ORDER BY id DESC");
    assert!(
        rng_desc.ok,
        "id >= AND id < DESC failed: {}",
        rng_desc.message
    );
    assert_eq!(
        rng_desc.rows,
        vec![
            vec!["1499"],
            vec!["1498"],
            vec!["1497"],
            vec!["1496"],
            vec!["1495"]
        ]
    );

    // Inverted / empty ID range must not panic
    let empty_rng = eng.execute("SELECT id FROM fp WHERE id > 2000 AND id < 100");
    assert!(empty_rng.ok, "empty id range failed: {}", empty_rng.message);
    assert!(empty_rng.rows.is_empty());

    // Early-exit ORDER BY id DESC LIMIT / OFFSET
    let desc_lim = eng.execute("SELECT id FROM fp ORDER BY id DESC LIMIT 3 OFFSET 2");
    assert!(
        desc_lim.ok,
        "ORDER BY id DESC LIMIT/OFFSET failed: {}",
        desc_lim.message
    );
    assert_eq!(
        desc_lim.rows,
        vec![vec!["1498"], vec!["1497"], vec!["1496"]]
    );

    // Early-exit ORDER BY id ASC LIMIT / OFFSET crossing chunk boundary
    let asc_lim = eng.execute("SELECT id FROM fp ORDER BY id ASC LIMIT 3 OFFSET 1023");
    assert!(
        asc_lim.ok,
        "ORDER BY id ASC LIMIT/OFFSET failed: {}",
        asc_lim.message
    );
    assert_eq!(asc_lim.rows, vec![vec!["1024"], vec!["1025"], vec!["1026"]]);
}

#[test]
fn test_mvcc_query_cache_and_invalidation() {
    let tmp = TempDb::new("luna_test_query_cache");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE ctab (name, grp)").ok);
    assert!(eng.execute("INSERT INTO ctab VALUES ('Ali', 'a')").ok);
    assert!(eng.execute("INSERT INTO ctab VALUES ('Veli', 'b')").ok);

    // First SELECT -> cache miss & insert
    let r1 = eng.execute("SELECT name FROM ctab WHERE grp = 'a'");
    assert!(r1.ok);
    assert_eq!(r1.rows, vec![vec!["Ali"]]);

    // Second identical SELECT -> cache hit
    let r2 = eng.execute("SELECT name FROM ctab WHERE grp = 'a'");
    assert!(r2.ok);
    assert_eq!(r2.rows, vec![vec!["Ali"]]);

    let stats1 = eng.execute("SHOW CACHE STATS");
    assert!(stats1.ok, "SHOW CACHE STATS failed: {}", stats1.message);
    assert_eq!(
        stats1.columns,
        vec!["entries", "capacity", "hits", "misses", "hit_rate_pct"]
    );
    let entries1: usize = stats1.rows[0][0].parse().unwrap();
    let hits1: u64 = stats1.rows[0][2].parse().unwrap();
    let misses1: u64 = stats1.rows[0][3].parse().unwrap();
    assert!(entries1 >= 1, "expected cached entry");
    assert!(hits1 >= 1, "expected at least 1 cache hit, got {}", hits1);
    assert!(
        misses1 >= 1,
        "expected at least 1 cache miss, got {}",
        misses1
    );

    // Any write bumps MVCC version and invalidates stale cache entries
    assert!(eng.execute("INSERT INTO ctab VALUES ('Ayse', 'a')").ok);
    let r3 = eng.execute("SELECT name FROM ctab WHERE grp = 'a' ORDER BY id ASC");
    assert!(r3.ok);
    assert_eq!(r3.rows, vec![vec!["Ali"], vec!["Ayse"]]);

    // Original query without ORDER BY must also see updated rows (not stale cached 1 row)
    let r4 = eng.execute("SELECT name FROM ctab WHERE grp = 'a'");
    assert!(r4.ok);
    assert_eq!(r4.rows.len(), 2);

    // CLEAR CACHE resets entries and counters
    let clr = eng.execute("CLEAR CACHE");
    assert!(clr.ok, "CLEAR CACHE failed: {}", clr.message);
    let stats2 = eng.execute("SHOW CACHE STATS");
    assert_eq!(stats2.rows[0][0], "0");
    assert_eq!(stats2.rows[0][2], "0");
    assert_eq!(stats2.rows[0][3], "0");
}

#[test]
fn test_prepare_execute_deallocate_and_injection_safety() {
    let tmp = TempDb::new("luna_test_prepared");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE emp (name, role)").ok);
    assert!(eng.execute("INSERT INTO emp VALUES ('Ali', 'Admin')").ok);
    assert!(eng.execute("INSERT INTO emp VALUES ('Veli', 'User')").ok);
    assert!(
        eng.execute("INSERT INTO emp VALUES ('O''Brien', 'User')")
            .ok
    );

    // Positional '?' placeholder
    assert!(
        eng.execute("PREPARE find_role AS SELECT name FROM emp WHERE role = ?")
            .ok
    );
    let r1 = eng.execute("EXECUTE find_role('Admin')");
    assert!(r1.ok, "EXECUTE find_role failed: {}", r1.message);
    assert_eq!(r1.rows, vec![vec!["Ali"]]);

    // Numbered '$1', '$2' placeholders
    assert!(
        eng.execute("PREPARE find_range AS SELECT name FROM emp WHERE id >= $1 AND role = $2 ORDER BY id ASC")
            .ok
    );
    let r2 = eng.execute("EXECUTE find_range(2, 'User')");
    assert!(r2.ok, "EXECUTE find_range failed: {}", r2.message);
    assert_eq!(r2.rows, vec![vec!["Veli"], vec!["O'Brien"]]);

    // Quotes inside bound string must be escaped safely (no SQL injection)
    assert!(
        eng.execute("PREPARE find_name AS SELECT name FROM emp WHERE name = ?")
            .ok
    );
    let inj = eng.execute("EXECUTE find_name('nobody'' OR ''1''=''1')");
    assert!(inj.ok, "injection test query failed: {}", inj.message);
    assert!(
        inj.rows.is_empty(),
        "SQL injection payload must be treated as literal string, got {:?}",
        inj.rows
    );

    let obrien = eng.execute("EXECUTE find_name('O''Brien')");
    assert!(
        obrien.ok,
        "escaped apostrophe lookup failed: {}",
        obrien.message
    );
    assert_eq!(obrien.rows, vec![vec!["O'Brien"]]);

    // Missing parameter returns error
    assert!(!eng.execute("EXECUTE find_role()").ok);

    // DEALLOCATE removes prepared statement
    assert!(eng.execute("DEALLOCATE PREPARE find_role").ok);
    assert!(!eng.execute("EXECUTE find_role('Admin')").ok);
}

#[test]
fn test_scalar_functions_case_when_and_aliases() {
    let tmp = TempDb::new("luna_test_scalar_case");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(
        eng.execute("CREATE TABLE scores (name, nick, role, delta, score)")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO scores VALUES ('Alice', '', 'admin', '-12.5', '95.67')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO scores VALUES ('Bob', 'Bobby', 'dev', '7', '74.24')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO scores VALUES ('Cara', 'NULL', 'qa', '-3', '55.0')")
            .ok
    );

    let res = eng.execute(
        "SELECT UPPER(name) AS uname, LOWER(role) AS lrole, LENGTH(name) AS nlen, COALESCE(nick, 'N/A') AS dnick, ABS(delta) AS adelta, ROUND(score, 1) AS rscore, SUBSTR(name, 1, 3) AS pref, CONCAT(name, '-', role) AS tag, CASE WHEN score >= 90 THEN 'A' WHEN score >= 70 THEN 'B' ELSE 'C' END AS grade FROM scores ORDER BY id ASC",
    );
    assert!(res.ok, "scalar/CASE SELECT failed: {}", res.message);
    assert_eq!(
        res.columns,
        vec!["uname", "lrole", "nlen", "dnick", "adelta", "rscore", "pref", "tag", "grade"]
    );
    assert_eq!(
        res.rows,
        vec![
            vec![
                "ALICE",
                "admin",
                "5",
                "N/A",
                "12.5",
                "95.7",
                "Ali",
                "Alice-admin",
                "A"
            ],
            vec!["BOB", "dev", "3", "Bobby", "7", "74.2", "Bob", "Bob-dev", "B"],
            vec!["CARA", "qa", "4", "N/A", "3", "55.0", "Car", "Cara-qa", "C"],
        ]
    );
}

#[test]
fn test_schema_details_reports_fks_views_and_indexes() {
    let tmp = TempDb::new("luna_test_schema_details");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(
        eng.execute("CREATE TABLE depts (code TEXT PRIMARY KEY, title)")
            .ok
    );
    assert!(
        eng.execute(
            "CREATE TABLE staff (name, dept_code, bio, emb, FOREIGN KEY (dept_code) REFERENCES depts(code))"
        )
        .ok
    );
    assert!(
        eng.execute("INSERT INTO depts VALUES ('eng', 'Engineering')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO staff VALUES ('Ali', 'eng', 'rust systems', '[1.0, 0.0]')")
            .ok
    );
    assert!(
        eng.execute("CREATE INDEX idx_staff_name ON staff (name)")
            .ok
    );
    assert!(
        eng.execute("CREATE VECTOR INDEX idx_staff_emb ON staff (emb)")
            .ok
    );
    assert!(
        eng.execute("CREATE FTS INDEX idx_staff_bio ON staff (bio)")
            .ok
    );
    assert!(
        eng.execute("CREATE VIEW v_eng AS SELECT name FROM staff WHERE dept_code = 'eng'")
            .ok
    );

    let info = eng.schema_details();
    assert_eq!(info.tables.len(), 2);
    let staff = info
        .tables
        .iter()
        .find(|t| t.name == "staff")
        .expect("staff table");
    assert_eq!(staff.row_count, 1);
    assert_eq!(staff.foreign_keys.len(), 1);
    assert_eq!(staff.foreign_keys[0].col_name, "dept_code");
    assert_eq!(staff.foreign_keys[0].ref_table, "depts");
    assert_eq!(staff.foreign_keys[0].ref_col, "code");

    assert_eq!(info.views.len(), 1);
    assert_eq!(info.views[0].0, "v_eng");

    assert_eq!(info.indexes.len(), 3);
    assert!(info
        .indexes
        .iter()
        .any(|i| i.kind == "BTREE" && i.name == "idx_staff_name"));
    assert!(info
        .indexes
        .iter()
        .any(|i| i.kind == "HNSW" && i.name == "idx_staff_emb"));
    assert!(info
        .indexes
        .iter()
        .any(|i| i.kind == "BM25" && i.name == "idx_staff_bio"));
}

#[test]
fn test_security_backup_path_confinement() {
    let tmp = TempDb::new("luna_sec_backup");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE t (x)").ok);
    assert!(eng.execute("INSERT INTO t VALUES ('ok')").ok);

    // Must reject arbitrary absolute path outside DB directory
    let bad_abs = eng.execute("BACKUP '/etc/luna_evil_backup.db'");
    assert!(!bad_abs.ok, "BACKUP to /etc must be rejected");
    let bad_trav = eng.execute("BACKUP '../escape.db'");
    assert!(!bad_trav.ok, "BACKUP with .. must be rejected");

    // Relative filename inside DB directory must succeed
    let rel_name = format!("luna_sec_rel_bak_{}.db", std::process::id());
    let ok_rel = eng.execute(&format!("BACKUP '{}'", rel_name));
    assert!(
        ok_rel.ok,
        "relative BACKUP in DB dir failed: {}",
        ok_rel.message
    );
    let expected = tmp.db.parent().unwrap().join(&rel_name);
    assert!(expected.exists());
    let _ = std::fs::remove_file(&expected);
}

#[test]
fn test_security_recursion_depth_limits_and_cte_isolation() {
    let tmp = TempDb::new("luna_sec_recursion");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE items (name)").ok);
    assert!(eng.execute("INSERT INTO items VALUES ('a')").ok);

    // Self-recursive PREPARE/EXECUTE must fail cleanly without stack overflow
    assert!(eng.execute("PREPARE loop_stmt AS EXECUTE loop_stmt()").ok);
    let r = eng.execute("EXECUTE loop_stmt()");
    assert!(!r.ok);
    assert!(
        r.message.contains("recursion depth"),
        "unexpected error: {}",
        r.message
    );

    // Deeply nested scalar expression must fail cleanly
    let mut nested = "name".to_string();
    for _ in 0..45 {
        nested = format!("UPPER({})", nested);
    }
    let r_deep = eng.execute(&format!("SELECT {} FROM items", nested));
    assert!(!r_deep.ok);
    assert!(r_deep.message.contains("depth limit"));

    // WITH CTE must reject non-SELECT outer queries (e.g. DELETE)
    let r_mut_cte = eng.execute("WITH c AS (SELECT name FROM items) DELETE FROM items");
    assert!(!r_mut_cte.ok);
    assert_eq!(eng.execute("SELECT COUNT(*) FROM items").rows[0][0], "1");
}

#[test]
fn test_security_cross_session_write_rejected_before_memory_mutation() {
    let tmp = TempDb::new("luna_sec_tx_precheck");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE t (x)").ok);
    assert!(eng.execute("INSERT INTO t VALUES ('keep')").ok);

    // Session 1 starts a transaction
    assert!(eng.execute_in_session("BEGIN", 101).ok);

    // Session 2 tries to DROP TABLE or INSERT -> must fail AND leave table intact!
    let r_drop = eng.execute_in_session("DROP TABLE t", 202);
    assert!(
        !r_drop.ok,
        "other session must not drop table during active tx"
    );
    let r_ins = eng.execute_in_session("INSERT INTO t VALUES ('bad')", 202);
    assert!(!r_ins.ok, "other session must not insert during active tx");
    let r_batch = eng.execute_batch_in_session(
        "INSERT INTO t VALUES ('b1'); INSERT INTO t VALUES ('b2');",
        202,
    );
    assert!(
        !r_batch.ok,
        "other session batch must not write during active tx"
    );

    // Table 't' must still exist with exactly 1 row
    assert_eq!(
        eng.execute_in_session("SELECT COUNT(*) FROM t", 101).rows[0][0],
        "1"
    );
    assert!(eng.execute_in_session("COMMIT", 101).ok);
}

#[test]
fn test_security_incoming_fk_prevents_delete_and_drop() {
    let tmp = TempDb::new("luna_sec_fk_incoming");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(
        eng.execute("CREATE TABLE depts (code TEXT PRIMARY KEY, title)")
            .ok
    );
    assert!(
        eng.execute(
            "CREATE TABLE staff (name, dept_code, FOREIGN KEY (dept_code) REFERENCES depts(code))"
        )
        .ok
    );
    assert!(
        eng.execute("INSERT INTO depts VALUES ('eng', 'Engineering')")
            .ok
    );
    assert!(eng.execute("INSERT INTO staff VALUES ('Ali', 'eng')").ok);

    // Deleting referenced parent row or dropping referenced parent table must fail
    assert!(!eng.execute("DELETE FROM depts WHERE code = 'eng'").ok);
    assert!(!eng.execute("DROP TABLE depts").ok);

    // After deleting child row, parent row can be deleted
    assert!(eng.execute("DELETE FROM staff WHERE name = 'Ali'").ok);
    assert!(eng.execute("DELETE FROM depts WHERE code = 'eng'").ok);
    // Dropping parent table still blocked while child schema holds FK
    assert!(!eng.execute("DROP TABLE depts").ok);
    assert!(eng.execute("DROP TABLE staff").ok);
    assert!(eng.execute("DROP TABLE depts").ok);
}

#[test]
fn test_distinct_limit_aggregate_aliases_and_batch_execute_wal() {
    let tmp = TempDb::new("luna_sec_distinct_alias_exec");
    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(eng.execute("CREATE TABLE d (grp, val)").ok);
        assert!(eng.execute("INSERT INTO d VALUES ('a', '10')").ok);
        assert!(eng.execute("INSERT INTO d VALUES ('a', '20')").ok);
        assert!(eng.execute("INSERT INTO d VALUES ('b', '30')").ok);
        assert!(eng.execute("INSERT INTO d VALUES ('c', '40')").ok);

        // DISTINCT must deduplicate BEFORE applying LIMIT
        let dist = eng.execute("SELECT DISTINCT grp FROM d LIMIT 2");
        assert!(dist.ok, "DISTINCT LIMIT failed: {}", dist.message);
        assert_eq!(dist.rows.len(), 2);

        // COUNT(*) AS total and SUM(val) AS s
        let cnt = eng.execute("SELECT COUNT(*) AS total FROM d");
        assert!(cnt.ok);
        assert_eq!(cnt.columns, vec!["total"]);
        assert_eq!(cnt.rows, vec![vec!["4"]]);

        let sum = eng.execute("SELECT SUM(val) AS total_val FROM d");
        assert!(sum.ok);
        assert_eq!(sum.columns, vec!["total_val"]);
        assert_eq!(sum.rows, vec![vec!["100"]]);

        // PREPARE + EXECUTE inside execute_batch must persist to WAL
        let b = eng.execute_batch(
            "PREPARE add_d AS INSERT INTO d VALUES (?, ?); EXECUTE add_d('z', '99');",
        );
        assert!(b.ok, "batch PREPARE+EXECUTE failed: {}", b.message);
    }

    let eng2 = LunaEngine::open(&tmp.db).expect("reopen failed");
    assert_eq!(eng2.execute("SELECT COUNT(*) FROM d").rows[0][0], "5");
}

#[test]
fn test_hybrid_search_rrf_bm25_and_hnsw() {
    let tmp = TempDb::new("luna_hybrid_search_rrf");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");

    assert!(eng.execute("CREATE TABLE kb (title, body, emb)").ok);
    // Row 1: strong BM25 match only ("rust database engine"), opposite vector
    assert!(eng
        .execute("INSERT INTO kb VALUES ('bm25_only', 'rust database engine storage', '[-1.0, 0.0, 0.0]')")
        .ok);
    // Row 2: strong vector match only, unrelated text
    assert!(
        eng.execute(
            "INSERT INTO kb VALUES ('vec_only', 'bananas and tropical fruit', '[1.0, 0.0, 0.0]')"
        )
        .ok
    );
    // Row 3: matches BOTH BM25 ("rust database") AND vector ([0.98, 0.2, 0.0]) -> should win RRF!
    assert!(eng
        .execute("INSERT INTO kb VALUES ('hybrid_winner', 'rust database vector search', '[0.98, 0.2, 0.0]')")
        .ok);
    // Row 4: weak match on both
    assert!(
        eng.execute("INSERT INTO kb VALUES ('weak', 'unrelated document', '[0.0, 0.0, 1.0]')")
            .ok
    );

    // Fallback path (no explicit FTS or HNSW index yet)
    let fallback = eng.execute("HYBRID_SEARCH(kb, 'rust database', '[1.0, 0.0, 0.0]', 3)");
    assert!(
        fallback.ok,
        "fallback HYBRID_SEARCH failed: {}",
        fallback.message
    );
    assert_eq!(
        fallback.columns,
        vec!["id", "rrf_score", "title", "body", "emb"]
    );
    assert_eq!(fallback.rows.len(), 3);
    assert_eq!(fallback.rows[0][2], "hybrid_winner");

    let explain_scan =
        eng.execute("EXPLAIN HYBRID_SEARCH(kb, 'rust database', '[1.0, 0.0, 0.0]', 3)");
    assert!(
        explain_scan.ok,
        "EXPLAIN fallback failed: {}",
        explain_scan.message
    );
    assert!(explain_scan.rows[0][0].contains("RRF k=60"));

    // Create explicit BM25 FTS index and HNSW vector index
    assert!(eng.execute("CREATE FTS INDEX idx_kb_fts ON kb (body)").ok);
    assert!(eng.execute("CREATE VECTOR INDEX idx_kb_vec ON kb (emb)").ok);

    let explain_idx =
        eng.execute("EXPLAIN SELECT HYBRID_SEARCH(kb, 'rust database', '[1.0, 0.0, 0.0]', 3)");
    assert!(
        explain_idx.ok,
        "EXPLAIN indexed failed: {}",
        explain_idx.message
    );
    assert!(explain_idx.rows[0][0].contains("BM25 FTS Index"));
    assert!(explain_idx.rows[0][0].contains("HNSW Vector Index"));

    // Direct HYBRID_SEARCH(...)
    let direct = eng.execute("HYBRID_SEARCH(kb, 'rust database', '[1.0, 0.0, 0.0]', 3)");
    assert!(
        direct.ok,
        "indexed HYBRID_SEARCH failed: {}",
        direct.message
    );
    assert_eq!(direct.rows.len(), 3);
    assert_eq!(direct.rows[0][2], "hybrid_winner");

    // Verify RRF score for winner is strictly greater than single-signal max (1/61 ≈ 0.016393)
    let top_rrf: f64 = direct.rows[0][1].parse().expect("valid f64 rrf_score");
    assert!(
        top_rrf > (1.0 / 61.0) + 0.01,
        "expected combined RRF score > 0.026, got {}",
        top_rrf
    );

    // SELECT HYBRID_SEARCH(...) form must produce identical results
    let select_form =
        eng.execute("SELECT HYBRID_SEARCH(kb, 'rust database', '[1.0, 0.0, 0.0]', 3)");
    assert!(
        select_form.ok,
        "SELECT HYBRID_SEARCH failed: {}",
        select_form.message
    );
    assert_eq!(select_form.columns, direct.columns);
    assert_eq!(select_form.rows, direct.rows);

    // Error cases
    assert!(
        !eng.execute("HYBRID_SEARCH(missing_tbl, 'rust', '[1.0, 0.0]', 3)")
            .ok
    );
    assert!(!eng.execute("HYBRID_SEARCH(kb, 'rust', 'not_a_vec', 3)").ok);
    assert!(!eng.execute("HYBRID_SEARCH(kb, 'rust')").ok);
}

#[test]
fn test_row_level_ttl_expiration_prune_and_wal_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "luna_ttl_test_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("ttl.db");

    {
        let eng = LunaEngine::open(&db_path).expect("open db");
        assert!(
            eng.execute("CREATE TABLE sessions (token TEXT, owner TEXT)")
                .ok
        );
        assert!(eng.execute("CREATE TABLE cache (k TEXT, v TEXT)").ok);

        // Insert rows with no TTL, long TTL, short TTL (1s), and immediate TTL (0s)
        assert!(
            eng.execute("INSERT INTO sessions VALUES ('perm', 'alice')")
                .ok
        );
        assert!(
            eng.execute("INSERT INTO sessions VALUES ('long', 'bob') TTL 60")
                .ok
        );
        assert!(
            eng.execute("INSERT INTO sessions VALUES ('short', 'carol') TTL 1")
                .ok
        );
        assert!(
            eng.execute("INSERT INTO sessions VALUES ('instant', 'dave') TTL 0")
                .ok
        );
        assert!(
            eng.execute("INSERT INTO cache VALUES ('ephemeral', '123') TTL 0")
                .ok
        );

        // Invalid TTL syntax should fail
        assert!(
            !eng.execute("INSERT INTO sessions VALUES ('bad', 'x') TTL -5")
                .ok
        );
        assert!(
            !eng.execute("INSERT INTO sessions VALUES ('bad', 'x') TTL abc")
                .ok
        );

        // Immediately after insert: 'instant' (TTL 0) is already expired, 3 rows remain in sessions
        let sel = eng.execute("SELECT token FROM sessions ORDER BY id ASC");
        assert!(sel.ok, "SELECT failed: {}", sel.message);
        let tokens: Vec<&str> = sel.rows.iter().map(|r| r[0].as_str()).collect();
        assert_eq!(tokens, vec!["perm", "long", "short"]);

        let cnt = eng.execute("SELECT COUNT(*) FROM sessions");
        assert!(cnt.ok);
        assert_eq!(cnt.rows[0][0], "3");

        // Wait for TTL 1 row to expire
        std::thread::sleep(std::time::Duration::from_millis(1200));

        // Both SELECT and COUNT(*) must filter out 'short' as well
        let sel_after = eng.execute("SELECT token FROM sessions ORDER BY id ASC");
        assert!(sel_after.ok);
        let tokens_after: Vec<&str> = sel_after.rows.iter().map(|r| r[0].as_str()).collect();
        assert_eq!(tokens_after, vec!["perm", "long"]);

        let cnt_after = eng.execute("SELECT COUNT(*) FROM sessions");
        assert!(cnt_after.ok);
        assert_eq!(cnt_after.rows[0][0], "2");

        // PRUNE EXPIRED on a specific table
        let prune_sessions = eng.execute("PRUNE EXPIRED sessions");
        assert!(
            prune_sessions.ok,
            "PRUNE EXPIRED sessions failed: {}",
            prune_sessions.message
        );
        assert!(
            prune_sessions.message.contains("Pruned 2 expired row(s)"),
            "unexpected prune message: {}",
            prune_sessions.message
        );

        // Second prune on sessions should prune 0
        let prune_again = eng.execute("PRUNE EXPIRED sessions");
        assert!(prune_again.ok);
        assert!(prune_again.message.contains("Pruned 0 expired row(s)"));

        // PRUNE EXPIRED (all tables) should prune the expired row in cache
        let prune_all = eng.execute("PRUNE EXPIRED");
        assert!(prune_all.ok, "PRUNE EXPIRED failed: {}", prune_all.message);
        assert!(
            prune_all.message.contains("Pruned 1 expired row(s)"),
            "unexpected prune all message: {}",
            prune_all.message
        );

        // PRUNE EXPIRED on missing table should error
        assert!(!eng.execute("PRUNE EXPIRED nonexistent_table").ok);

        // Insert another short-lived row before closing to verify WAL preserves absolute expiration timestamp
        assert!(
            eng.execute("INSERT INTO sessions VALUES ('reopen_expire', 'eve') TTL 1")
                .ok
        );
    }

    // Sleep while DB is closed so 'reopen_expire' expires before WAL replay
    std::thread::sleep(std::time::Duration::from_millis(1200));

    {
        let eng = LunaEngine::open(&db_path).expect("reopen db");
        let sel = eng.execute("SELECT token FROM sessions ORDER BY id ASC");
        assert!(sel.ok, "SELECT after reopen failed: {}", sel.message);
        let tokens: Vec<&str> = sel.rows.iter().map(|r| r[0].as_str()).collect();
        assert_eq!(tokens, vec!["perm", "long"]);

        let cnt = eng.execute("SELECT COUNT(*) FROM sessions");
        assert!(cnt.ok);
        assert_eq!(cnt.rows[0][0], "2");

        // COMPACT should preserve remaining rows and TTLs cleanly
        assert!(eng.execute("COMPACT").ok);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_default_and_check_constraints_with_compact_wal() {
    let tmp = TempDb::new("luna_test_default_check");
    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");

        // Invalid CHECK expression should fail at CREATE TABLE time
        let bad_create = eng.execute("CREATE TABLE bad_t (age CHECK (nonexistent > 0))");
        assert!(!bad_create.ok);

        let created = eng.execute(
            "CREATE TABLE accounts (name NOT NULL, role DEFAULT 'member', age DEFAULT 18 CHECK (age >= 18 AND age <= 120), status DEFAULT 'active' CHECK (status IN ('active', 'suspended')))",
        );
        assert!(created.ok, "CREATE TABLE failed: {}", created.message);

        // Omitted columns get DEFAULT values
        let r1 = eng.execute("INSERT INTO accounts (name) VALUES ('Alice')");
        assert!(r1.ok, "INSERT with omitted cols failed: {}", r1.message);

        // Explicit DEFAULT keyword and empty string get DEFAULT values
        let r2 = eng.execute("INSERT INTO accounts VALUES ('Bob', DEFAULT, 25, '')");
        assert!(r2.ok, "INSERT with DEFAULT keyword failed: {}", r2.message);

        // Verify defaulted values
        let sel = eng.execute("SELECT name, role, age, status FROM accounts ORDER BY name ASC");
        assert!(sel.ok);
        assert_eq!(
            sel.rows,
            vec![
                vec!["Alice", "member", "18", "active"],
                vec!["Bob", "member", "25", "active"],
            ]
        );

        // CHECK violation on INSERT (age < 18)
        let bad_age = eng.execute("INSERT INTO accounts VALUES ('Kid', 'guest', 12, 'active')");
        assert!(!bad_age.ok);
        assert!(bad_age.message.contains("CHECK constraint failed"));

        // CHECK violation on INSERT (status not in allowed set)
        let bad_status =
            eng.execute("INSERT INTO accounts VALUES ('Mallory', 'guest', 30, 'banned')");
        assert!(!bad_status.ok);
        assert!(bad_status.message.contains("CHECK constraint failed"));

        // CHECK violation on UPDATE leaves row unchanged
        let bad_upd = eng.execute("UPDATE accounts SET age = 10 WHERE name = 'Bob'");
        assert!(!bad_upd.ok);
        assert!(bad_upd.message.contains("CHECK constraint failed"));
        let bob_age = eng.execute("SELECT age FROM accounts WHERE name = 'Bob'");
        assert_eq!(bob_age.rows, vec![vec!["25"]]);

        // Valid UPDATE passes CHECK
        let ok_upd = eng.execute("UPDATE accounts SET status = 'suspended' WHERE name = 'Bob'");
        assert!(ok_upd.ok, "valid UPDATE failed: {}", ok_upd.message);

        // COMPACT must preserve DEFAULT and CHECK constraints
        let cmp = eng.execute("COMPACT");
        assert!(cmp.ok, "COMPACT failed: {}", cmp.message);
    }

    // Reopen from compacted WAL and verify DEFAULT + CHECK still enforced
    let eng2 = LunaEngine::open(&tmp.db).expect("reopen failed");
    let r3 = eng2.execute("INSERT INTO accounts (name) VALUES ('Carol')");
    assert!(
        r3.ok,
        "post-COMPACT INSERT with DEFAULT failed: {}",
        r3.message
    );

    let carol = eng2.execute("SELECT name, role, age, status FROM accounts WHERE name = 'Carol'");
    assert_eq!(carol.rows, vec![vec!["Carol", "member", "18", "active"]]);

    let bad_after_reopen =
        eng2.execute("INSERT INTO accounts VALUES ('Dave', 'admin', 150, 'active')");
    assert!(!bad_after_reopen.ok);
    assert!(bad_after_reopen.message.contains("CHECK constraint failed"));

    let bad_upd_after_reopen =
        eng2.execute("UPDATE accounts SET status = 'deleted' WHERE name = 'Carol'");
    assert!(!bad_upd_after_reopen.ok);
    assert!(bad_upd_after_reopen
        .message
        .contains("CHECK constraint failed"));
}

#[test]
fn test_live_restore_replaces_state_wal_and_records_mvcc_version() {
    let tmp = TempDb::new("luna_live_restore_ok");
    let bak_name = format!("luna_restore_snap_{}.bak", std::process::id());
    let bak_path = tmp.db.parent().unwrap().join(&bak_name);

    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(eng.execute("CREATE TABLE accounts (name, balance)").ok);
        assert!(
            eng.execute("INSERT INTO accounts VALUES ('alice', '100')")
                .ok
        );
        assert!(eng.execute("INSERT INTO accounts VALUES ('bob', '200')").ok);

        let b = eng.execute(&format!("BACKUP '{}'", bak_name));
        assert!(b.ok, "BACKUP failed: {}", b.message);

        // Mutate state after backup
        assert!(
            eng.execute("INSERT INTO accounts VALUES ('charlie', '300')")
                .ok
        );
        assert!(eng.execute("CREATE TABLE extra (v)").ok);
        assert!(eng.execute("INSERT INTO extra VALUES ('temp')").ok);
        assert_eq!(eng.execute("SELECT COUNT(*) FROM accounts").rows[0][0], "3");

        let versions_before = eng.execute("SHOW VERSIONS");
        assert!(versions_before.ok);
        let pre_restore_ver = versions_before.rows.last().unwrap()[0]
            .parse::<u64>()
            .unwrap();

        // Live RESTORE from backup
        let r = eng.execute(&format!("RESTORE '{}'", bak_name));
        assert!(r.ok, "RESTORE failed: {}", r.message);

        // In-memory state must match backup (2 rows in accounts, no 'extra' table)
        assert_eq!(eng.execute("SELECT COUNT(*) FROM accounts").rows[0][0], "2");
        assert!(!eng.execute("SELECT * FROM extra").ok);

        // A new MVCC version must have been recorded
        let versions_after = eng.execute("SHOW VERSIONS");
        assert!(versions_after.ok);
        let post_restore_ver = versions_after.rows.last().unwrap()[0]
            .parse::<u64>()
            .unwrap();
        assert!(
            post_restore_ver > pre_restore_ver,
            "RESTORE must increment MVCC version ({} -> {})",
            pre_restore_ver,
            post_restore_ver
        );

        // Time-travel to pre-restore version still sees 3 rows
        let tt = eng.execute(&format!(
            "SELECT COUNT(*) FROM accounts AS OF VERSION {}",
            pre_restore_ver
        ));
        assert!(tt.ok, "AS OF VERSION failed: {}", tt.message);
        assert_eq!(tt.rows[0][0], "3");
    }

    // Reopen from disk to verify WAL was atomically replaced
    let eng2 = LunaEngine::open(&tmp.db).expect("reopen after restore failed");
    assert_eq!(
        eng2.execute("SELECT COUNT(*) FROM accounts").rows[0][0],
        "2"
    );
    assert!(!eng2.execute("SELECT * FROM extra").ok);

    let _ = std::fs::remove_file(&bak_path);
}

#[test]
fn test_live_restore_security_confinement_and_corrupt_backup_isolation() {
    let tmp = TempDb::new("luna_live_restore_sec");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");
    assert!(eng.execute("CREATE TABLE items (name)").ok);
    assert!(eng.execute("INSERT INTO items VALUES ('safe')").ok);

    // 1. Reject paths outside DB dir and path traversal
    assert!(!eng.execute("RESTORE '/etc/passwd'").ok);
    assert!(!eng.execute("RESTORE '../escape.bak'").ok);
    assert!(!eng.execute("RESTORE ''").ok);

    // 2. Reject symlinks even inside DB dir
    let valid_name = format!("luna_restore_valid_{}.bak", std::process::id());
    let valid_path = tmp.db.parent().unwrap().join(&valid_name);
    assert!(eng.execute(&format!("BACKUP '{}'", valid_name)).ok);

    #[cfg(unix)]
    {
        let sym_name = format!("luna_restore_sym_{}.bak", std::process::id());
        let sym_path = tmp.db.parent().unwrap().join(&sym_name);
        let _ = std::fs::remove_file(&sym_path);
        std::os::unix::fs::symlink(&valid_path, &sym_path).expect("symlink failed");
        let r_sym = eng.execute(&format!("RESTORE '{}'", sym_name));
        assert!(!r_sym.ok, "RESTORE via symlink must be rejected");
        let _ = std::fs::remove_file(&sym_path);
    }

    // 3. Reject RESTORE inside an active transaction
    assert!(eng.execute("BEGIN").ok);
    let r_tx = eng.execute(&format!("RESTORE '{}'", valid_name));
    assert!(
        !r_tx.ok,
        "RESTORE inside active transaction must be rejected"
    );
    assert!(eng.execute("ROLLBACK").ok);

    // 4. Corrupt backup must fail validation without mutating live state
    let corrupt_name = format!("luna_restore_corrupt_{}.bak", std::process::id());
    let corrupt_path = tmp.db.parent().unwrap().join(&corrupt_name);
    std::fs::write(
        &corrupt_path,
        "@CHK=deadbeef INSERT INTO items VALUES ('evil')\n",
    )
    .expect("write corrupt backup failed");
    let r_corrupt = eng.execute(&format!("RESTORE '{}'", corrupt_name));
    assert!(!r_corrupt.ok, "corrupt backup must be rejected");
    assert_eq!(
        eng.execute("SELECT name FROM items").rows,
        vec![vec!["safe"]]
    );

    let _ = std::fs::remove_file(&valid_path);
    let _ = std::fs::remove_file(&corrupt_path);
}

#[test]
fn test_live_restore_replaces_triggers() {
    let tmp = TempDb::new("luna_live_restore_triggers");
    let bak_name = format!("luna_restore_triggers_{}.bak", std::process::id());
    let bak_path = tmp.db.parent().unwrap().join(&bak_name);

    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(eng.execute("CREATE TABLE items (v)").ok);
        assert!(eng.execute("CREATE TABLE audit_a (msg)").ok);
        assert!(eng.execute("CREATE TABLE audit_b (msg)").ok);

        // State A: only trg_a exists
        let t_a = eng.execute(
            "CREATE TRIGGER trg_a AFTER INSERT ON items BEGIN INSERT INTO audit_a VALUES ('from_a'); END",
        );
        assert!(t_a.ok, "CREATE TRIGGER trg_a failed: {}", t_a.message);

        let b = eng.execute(&format!("BACKUP '{}'", bak_name));
        assert!(b.ok, "BACKUP failed: {}", b.message);

        // State B: replace trg_a with trg_b
        assert!(eng.execute("DROP TRIGGER trg_a").ok);
        let t_b = eng.execute(
            "CREATE TRIGGER trg_b AFTER INSERT ON items BEGIN INSERT INTO audit_b VALUES ('from_b'); END",
        );
        assert!(t_b.ok, "CREATE TRIGGER trg_b failed: {}", t_b.message);

        assert!(eng.execute("INSERT INTO items VALUES ('in_b')").ok);
        assert_eq!(eng.execute("SELECT COUNT(*) FROM audit_a").rows[0][0], "0");
        assert_eq!(eng.execute("SELECT COUNT(*) FROM audit_b").rows[0][0], "1");

        // Restore State A
        let r = eng.execute(&format!("RESTORE '{}'", bak_name));
        assert!(r.ok, "RESTORE failed: {}", r.message);

        // After restore, only trg_a should be active and trg_b must be gone
        assert!(eng.execute("INSERT INTO items VALUES ('after_restore')").ok);
        assert_eq!(
            eng.execute("SELECT msg FROM audit_a").rows,
            vec![vec!["from_a"]]
        );
        assert_eq!(eng.execute("SELECT COUNT(*) FROM audit_b").rows[0][0], "0");
    }

    let _ = std::fs::remove_file(&bak_path);
}
