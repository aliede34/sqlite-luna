use luna_core::LunaEngine;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static DT_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDb {
    db: PathBuf,
    wal: PathBuf,
}

impl TempDb {
    fn new(prefix: &str) -> Self {
        let n = DT_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let db = std::env::temp_dir().join(format!("{}_{}_{}.db", prefix, pid, n));
        let wal = PathBuf::from(format!("{}.wal", db.display()));
        let _ = fs::remove_file(&db);
        let _ = fs::remove_file(&wal);
        Self { db, wal }
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.db);
        let _ = fs::remove_file(&self.wal);
        let _ = fs::remove_file(format!("{}.lock", self.db.display()));
    }
}

#[test]
fn test_sql_datetime_functions_end_to_end() {
    let tmp = TempDb::new("luna_dt_test");
    let engine = LunaEngine::open(&tmp.db).expect("open db");

    assert!(
        engine
            .execute("CREATE TABLE events (name TEXT, ts TEXT, offset_secs INT)")
            .ok
    );
    assert!(
        engine
            .execute("INSERT INTO events VALUES ('launch', '2024-01-01T00:00:00Z', 3600)")
            .ok
    );
    assert!(
        engine
            .execute("INSERT INTO events VALUES ('epoch_row', '1700000000', -60)")
            .ok
    );

    // NOW() and UNIX_EPOCH()
    let res = engine.execute("SELECT NOW() AS now_ts, UNIX_EPOCH() AS ep FROM events LIMIT 1");
    assert!(res.ok, "select now/unix_epoch failed: {:?}", res.message);
    let rows = res.rows;
    assert_eq!(rows.len(), 1);
    let now_str = &rows[0][0];
    let ep_str = &rows[0][1];
    assert_eq!(now_str.len(), 20);
    assert!(now_str.ends_with('Z'));
    let ep: i64 = ep_str.parse().expect("valid epoch integer");
    assert!(ep > 1_700_000_000);

    // DATE_ADD with ISO-8601 string and epoch integer, positive & negative offsets
    let res = engine
        .execute("SELECT name, DATE_ADD(ts, offset_secs) AS shifted FROM events ORDER BY id ASC");
    assert!(res.ok, "select date_add failed: {:?}", res.message);
    let rows = res.rows;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], "launch");
    assert_eq!(rows[0][1], "2024-01-01T01:00:00Z");
    assert_eq!(rows[1][0], "epoch_row");
    assert_eq!(rows[1][1], "2023-11-14T22:12:20Z");

    // DATE_DIFF between columns/expressions/literals
    let res = engine.execute(
        "SELECT DATE_DIFF(DATE_ADD(ts, offset_secs), ts) AS diff_secs FROM events ORDER BY id ASC",
    );
    assert!(res.ok, "select date_diff failed: {:?}", res.message);
    let rows = res.rows;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], "3600");
    assert_eq!(rows[1][0], "-60");

    // DATE_DIFF with literal timestamps (including mixed ISO-8601 and epoch)
    let res = engine.execute(
        "SELECT DATE_DIFF('2024-01-02T00:00:00Z', '2024-01-01T00:00:00Z') AS d1, DATE_DIFF('2023-11-14T22:13:20Z', '1700000000') AS d2 FROM events LIMIT 1",
    );
    assert!(res.ok, "select literal date_diff failed: {:?}", res.message);
    let rows = res.rows;
    assert_eq!(rows[0][0], "86400");
    assert_eq!(rows[0][1], "0");
}
