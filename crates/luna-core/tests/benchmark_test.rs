use luna_core::LunaEngine;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique_temp_db(prefix: &str) -> (PathBuf, PathBuf) {
    let n = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let db = std::env::temp_dir().join(format!("{}_{}_{}.db", prefix, pid, n));
    let wal = PathBuf::from(format!("{}.wal", db.display()));
    let _ = fs::remove_file(&db);
    let _ = fs::remove_file(&wal);
    (db, wal)
}

#[test]
fn benchmark_read_write_throughput() {
    let (db_path, wal_path) = unique_temp_db("luna_bench");

    let eng = LunaEngine::open(&db_path).expect("open failed");
    assert!(eng.execute("CREATE TABLE bench (k, v)").ok);

    // 1. Batch Write: 10,000 rows
    let mut batch_sql = String::with_capacity(10_000 * 40);
    for i in 0..10_000 {
        batch_sql.push_str(&format!(
            "INSERT INTO bench VALUES ('key_{}', 'val_{}');",
            i, i
        ));
    }
    let t1 = Instant::now();
    let res_batch = eng.execute_batch(&batch_sql);
    let dt_batch = t1.elapsed();
    assert!(res_batch.ok);
    let batch_rps = 10_000.0 / dt_batch.as_secs_f64();

    // 2. OLTP Single-Row Write: 1,000 rows
    let t2 = Instant::now();
    for i in 0..1_000 {
        let r = eng.execute(&format!(
            "INSERT INTO bench VALUES ('single_{}', 'v_{}')",
            i, i
        ));
        assert!(r.ok);
    }
    let dt_single = t2.elapsed();
    let single_rps = 1_000.0 / dt_single.as_secs_f64();

    // 3. OLAP Full Scan: 11,000 rows
    let t3 = Instant::now();
    let sel = eng.execute("SELECT * FROM bench");
    let dt_scan = t3.elapsed();
    assert!(sel.ok);
    assert_eq!(sel.rows.len(), 11_000);
    let scan_rps = 11_000.0 / dt_scan.as_secs_f64();

    // 4. OLAP COUNT(*): 11,000 rows
    let t4 = Instant::now();
    let cnt = eng.execute("SELECT COUNT(*) FROM bench");
    let dt_cnt = t4.elapsed();
    assert!(cnt.ok);

    println!("=== sqlite-luna Yük Testi (Release) ===");
    println!(
        "1. Batch Yazma (10.000 satır): {:.2} ms ({:.0} satır/sn)",
        dt_batch.as_secs_f64() * 1000.0,
        batch_rps
    );
    println!(
        "2. Tekli OLTP Yazma (1.000 satır): {:.2} ms ({:.0} satır/sn)",
        dt_single.as_secs_f64() * 1000.0,
        single_rps
    );
    println!(
        "3. OLAP Tam Tarama (11.000 satır): {:.2} ms ({:.0} satır/sn)",
        dt_scan.as_secs_f64() * 1000.0,
        scan_rps
    );
    println!("4. OLAP COUNT(*) (11.000 satır): {} µs", dt_cnt.as_micros());

    let _ = fs::remove_file(&db_path);
    let _ = fs::remove_file(&wal_path);
}
