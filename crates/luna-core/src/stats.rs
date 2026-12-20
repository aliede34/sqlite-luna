use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use crate::{QueryResult, Table};

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStats {
    pub column: String,
    pub row_count: usize,
    pub distinct_count: usize,
    pub null_count: usize,
    pub null_pct: f64,
    pub min_val: Option<String>,
    pub max_val: Option<String>,
    pub est_bytes: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableStats {
    pub table_name: String,
    pub row_count: usize,
    pub est_bytes: usize,
    pub columns: Vec<ColumnStats>,
}

#[derive(Debug, Default)]
pub struct StatsCatalog {
    entries: RwLock<HashMap<String, TableStats>>,
}

impl StatsCatalog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, stats: TableStats) {
        if let Ok(mut guard) = self.entries.write() {
            guard.insert(stats.table_name.to_ascii_lowercase(), stats);
        }
    }

    pub fn get(&self, table_name: &str) -> Option<TableStats> {
        self.entries
            .read()
            .ok()
            .and_then(|guard| guard.get(&table_name.to_ascii_lowercase()).cloned())
    }

    pub fn remove(&self, table_name: &str) {
        if let Ok(mut guard) = self.entries.write() {
            guard.remove(&table_name.to_ascii_lowercase());
        }
    }
}

pub fn is_null_value(v: &str) -> bool {
    v.is_empty() || v.eq_ignore_ascii_case("NULL")
}

pub fn compare_stat_values(a: &str, b: &str) -> Ordering {
    match (a.trim().parse::<f64>(), b.trim().parse::<f64>()) {
        (Ok(na), Ok(nb)) if na.is_finite() && nb.is_finite() => na.total_cmp(&nb),
        _ => a.cmp(b),
    }
}

pub fn parse_table_name_arg(raw: &str) -> Option<String> {
    let cleaned = raw
        .trim()
        .trim_end_matches(';')
        .trim()
        .trim_matches(|c| c == '"' || c == '\'' || c == '`')
        .trim();
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned.to_string())
    }
}

fn find_table<'a>(tables: &'a HashMap<String, Arc<Table>>, name: &str) -> Option<&'a Arc<Table>> {
    tables.get(name).or_else(|| {
        tables
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v)
    })
}

pub fn compute_table_stats(table: &Table) -> TableStats {
    let row_count = table.rows.len();
    let col_count = table.columns.len();

    let mut distinct_sets: Vec<HashSet<&str>> = (0..col_count).map(|_| HashSet::new()).collect();
    let mut null_counts: Vec<usize> = vec![0; col_count];
    let mut min_vals: Vec<Option<&str>> = vec![None; col_count];
    let mut max_vals: Vec<Option<&str>> = vec![None; col_count];
    let mut col_bytes: Vec<usize> = table
        .columns
        .iter()
        .map(|c| c.len() + std::mem::size_of::<String>())
        .collect();

    for (_, row) in table.rows.iter() {
        for col_idx in 0..col_count {
            let cell = row.get(col_idx).map(|s| s.as_str()).unwrap_or("");
            col_bytes[col_idx] += cell.len() + std::mem::size_of::<String>();

            if is_null_value(cell) {
                null_counts[col_idx] += 1;
            } else {
                distinct_sets[col_idx].insert(cell);

                match min_vals[col_idx] {
                    None => min_vals[col_idx] = Some(cell),
                    Some(cur) if compare_stat_values(cell, cur) == Ordering::Less => {
                        min_vals[col_idx] = Some(cell);
                    }
                    _ => {}
                }

                match max_vals[col_idx] {
                    None => max_vals[col_idx] = Some(cell),
                    Some(cur) if compare_stat_values(cell, cur) == Ordering::Greater => {
                        max_vals[col_idx] = Some(cell);
                    }
                    _ => {}
                }
            }
        }
    }

    let mut columns = Vec::with_capacity(col_count);
    let mut total_bytes = table.name.len();

    for col_idx in 0..col_count {
        let null_count = null_counts[col_idx];
        let null_pct = if row_count == 0 {
            0.0
        } else {
            (null_count as f64 / row_count as f64) * 100.0
        };
        let est_bytes = col_bytes[col_idx];
        total_bytes += est_bytes;

        columns.push(ColumnStats {
            column: table.columns[col_idx].clone(),
            row_count,
            distinct_count: distinct_sets[col_idx].len(),
            null_count,
            null_pct,
            min_val: min_vals[col_idx].map(|s| s.to_string()),
            max_val: max_vals[col_idx].map(|s| s.to_string()),
            est_bytes,
        });
    }

    TableStats {
        table_name: table.name.clone(),
        row_count,
        est_bytes: total_bytes,
        columns,
    }
}

pub fn stats_to_query_result(stats: &TableStats, elapsed_us: u128, message: String) -> QueryResult {
    let columns = vec![
        "column".to_string(),
        "row_count".to_string(),
        "distinct_count".to_string(),
        "null_count".to_string(),
        "null_pct".to_string(),
        "min_val".to_string(),
        "max_val".to_string(),
        "est_bytes".to_string(),
    ];

    let rows = stats
        .columns
        .iter()
        .map(|c| {
            vec![
                c.column.clone(),
                c.row_count.to_string(),
                c.distinct_count.to_string(),
                c.null_count.to_string(),
                format!("{:.2}", c.null_pct),
                c.min_val.clone().unwrap_or_else(|| "NULL".to_string()),
                c.max_val.clone().unwrap_or_else(|| "NULL".to_string()),
                c.est_bytes.to_string(),
            ]
        })
        .collect();

    QueryResult {
        ok: true,
        engine_core: "OLAP-Core",
        elapsed_us,
        columns,
        rows,
        message,
    }
}

fn error_result(elapsed_us: u128, message: String) -> QueryResult {
    QueryResult {
        ok: false,
        engine_core: "OLAP-Core",
        elapsed_us,
        columns: vec![],
        rows: vec![],
        message,
    }
}

pub fn execute_analyze_table(
    tables: &HashMap<String, Arc<Table>>,
    catalog: &StatsCatalog,
    raw_arg: &str,
    start: Instant,
) -> QueryResult {
    let Some(table_name) = parse_table_name_arg(raw_arg) else {
        return error_result(
            start.elapsed().as_micros(),
            "Syntax error: expected ANALYZE TABLE <table_name>".to_string(),
        );
    };

    let Some(table) = find_table(tables, &table_name) else {
        return error_result(
            start.elapsed().as_micros(),
            format!("Table '{}' not found", table_name),
        );
    };

    let stats = compute_table_stats(table);
    let msg = format!(
        "Analyzed table '{}': {} rows, {} columns, ~{} bytes.",
        stats.table_name,
        stats.row_count,
        stats.columns.len(),
        stats.est_bytes
    );
    catalog.insert(stats.clone());
    stats_to_query_result(&stats, start.elapsed().as_micros(), msg)
}

pub fn execute_show_table_stats(
    tables: &HashMap<String, Arc<Table>>,
    catalog: &StatsCatalog,
    raw_arg: &str,
    start: Instant,
) -> QueryResult {
    let Some(table_name) = parse_table_name_arg(raw_arg) else {
        return error_result(
            start.elapsed().as_micros(),
            "Syntax error: expected SHOW TABLE STATS <table_name>".to_string(),
        );
    };

    let Some(table) = find_table(tables, &table_name) else {
        catalog.remove(&table_name);
        return error_result(
            start.elapsed().as_micros(),
            format!("Table '{}' not found", table_name),
        );
    };

    let (stats, cached) = match catalog.get(&table.name) {
        Some(s) => (s, true),
        None => (compute_table_stats(table), false),
    };

    let msg = format!(
        "Table '{}' stats ({}): {} rows, {} columns, ~{} bytes.",
        stats.table_name,
        if cached { "cached" } else { "live" },
        stats.row_count,
        stats.columns.len(),
        stats.est_bytes
    );
    stats_to_query_result(&stats, start.elapsed().as_micros(), msg)
}

#[cfg(test)]
mod tests {
    use crate::LunaEngine;

    fn temp_db_path(name: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("luna_stats_test_{}_{}.db", name, nanos))
    }

    #[test]
    fn analyze_and_show_table_stats_basic() {
        let path = temp_db_path("basic");
        let engine = LunaEngine::open(&path).unwrap();

        assert!(
            engine
                .execute("CREATE TABLE users (id INT, name TEXT, age INT)")
                .ok
        );
        assert!(
            engine
                .execute("INSERT INTO users VALUES (1, 'Alice', 30)")
                .ok
        );
        assert!(engine.execute("INSERT INTO users VALUES (2, 'Bob', 25)").ok);
        assert!(
            engine
                .execute("INSERT INTO users VALUES (3, 'Alice', NULL)")
                .ok
        );
        assert!(engine.execute("INSERT INTO users VALUES (4, '', 40)").ok);

        let res = engine.execute("ANALYZE TABLE users");
        assert!(res.ok, "ANALYZE failed: {}", res.message);
        assert_eq!(
            res.columns,
            vec![
                "column",
                "row_count",
                "distinct_count",
                "null_count",
                "null_pct",
                "min_val",
                "max_val",
                "est_bytes",
            ]
        );
        assert_eq!(res.rows.len(), 3);

        // id: 4 rows, 4 distinct, 0 nulls, 0.00%, min 1, max 4
        assert_eq!(res.rows[0][0], "id");
        assert_eq!(res.rows[0][1], "4");
        assert_eq!(res.rows[0][2], "4");
        assert_eq!(res.rows[0][3], "0");
        assert_eq!(res.rows[0][4], "0.00");
        assert_eq!(res.rows[0][5], "1");
        assert_eq!(res.rows[0][6], "4");
        assert!(res.rows[0][7].parse::<usize>().unwrap() > 0);

        // name: 4 rows, 2 distinct ('Alice', 'Bob'), 1 null (''), 25.00%, min 'Alice', max 'Bob'
        assert_eq!(res.rows[1][0], "name");
        assert_eq!(res.rows[1][1], "4");
        assert_eq!(res.rows[1][2], "2");
        assert_eq!(res.rows[1][3], "1");
        assert_eq!(res.rows[1][4], "25.00");
        assert_eq!(res.rows[1][5], "Alice");
        assert_eq!(res.rows[1][6], "Bob");

        // age: 4 rows, 3 distinct (25, 30, 40), 1 null (NULL), 25.00%, min 25, max 40
        assert_eq!(res.rows[2][0], "age");
        assert_eq!(res.rows[2][1], "4");
        assert_eq!(res.rows[2][2], "3");
        assert_eq!(res.rows[2][3], "1");
        assert_eq!(res.rows[2][4], "25.00");
        assert_eq!(res.rows[2][5], "25");
        assert_eq!(res.rows[2][6], "40");

        // SHOW TABLE STATS should return the cached stats
        let show = engine.execute("SHOW TABLE STATS users");
        assert!(show.ok, "SHOW TABLE STATS failed: {}", show.message);
        assert_eq!(show.rows, res.rows);
        assert!(show.message.contains("cached"));

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}.wal", path.display()));
    }

    #[test]
    fn show_table_stats_empty_and_numeric_ordering() {
        let path = temp_db_path("empty_and_num");
        let engine = LunaEngine::open(&path).unwrap();

        assert!(engine.execute("CREATE TABLE scores (id INT, val INT)").ok);

        // Empty table stats (live, before ANALYZE)
        let empty = engine.execute("SHOW TABLE STATS scores");
        assert!(empty.ok);
        assert_eq!(empty.rows.len(), 2);
        assert_eq!(empty.rows[0][1], "0");
        assert_eq!(empty.rows[0][2], "0");
        assert_eq!(empty.rows[0][3], "0");
        assert_eq!(empty.rows[0][4], "0.00");
        assert_eq!(empty.rows[0][5], "NULL");
        assert_eq!(empty.rows[0][6], "NULL");

        // Numeric ordering: 2 < 10 < 100 (not lexicographic "10" < "100" < "2")
        assert!(engine.execute("INSERT INTO scores VALUES (1, 100)").ok);
        assert!(engine.execute("INSERT INTO scores VALUES (2, 2)").ok);
        assert!(engine.execute("INSERT INTO scores VALUES (3, 10)").ok);

        let res = engine.execute("ANALYZE TABLE scores");
        assert!(res.ok);
        assert_eq!(res.rows[1][5], "2");
        assert_eq!(res.rows[1][6], "100");

        // Non-existent table returns error
        let missing = engine.execute("SHOW TABLE STATS no_such_table");
        assert!(!missing.ok);
        assert!(missing.message.contains("not found"));

        let missing_analyze = engine.execute("ANALYZE TABLE no_such_table");
        assert!(!missing_analyze.ok);
        assert!(missing_analyze.message.contains("not found"));

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}.wal", path.display()));
    }
}
