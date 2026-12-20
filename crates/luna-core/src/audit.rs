use std::collections::VecDeque;
use std::time::{SystemTime, UNIX_EPOCH};

/// Default maximum number of entries retained in the in-memory audit log ring buffer.
pub const DEFAULT_AUDIT_LOG_CAPACITY: usize = 500;

/// Column names returned by `SHOW AUDIT LOG [LIMIT n]`.
pub const AUDIT_LOG_COLUMNS: [&str; 6] = [
    "timestamp_utc",
    "session_id",
    "action",
    "target",
    "ok",
    "message",
];

/// A single timestamped audit log record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditEntry {
    pub timestamp_utc: String,
    pub session_id: u64,
    pub action: String,
    pub target: String,
    pub ok: bool,
    pub message: String,
}

/// Bounded ring buffer of [`AuditEntry`] records.
#[derive(Debug)]
pub struct AuditLog {
    entries: VecDeque<AuditEntry>,
    capacity: usize,
}

impl Default for AuditLog {
    fn default() -> Self {
        Self::new(DEFAULT_AUDIT_LOG_CAPACITY)
    }
}

impl AuditLog {
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: VecDeque::with_capacity(capacity.min(1024)),
            capacity,
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn record(
        &mut self,
        session_id: u64,
        action: impl Into<String>,
        target: impl Into<String>,
        ok: bool,
        message: impl Into<String>,
    ) {
        self.record_entry(AuditEntry {
            timestamp_utc: now_utc_timestamp(),
            session_id,
            action: action.into(),
            target: target.into(),
            ok,
            message: message.into(),
        });
    }

    pub fn record_entry(&mut self, entry: AuditEntry) {
        if self.capacity == 0 {
            return;
        }
        while self.entries.len() >= self.capacity {
            self.entries.pop_front();
        }
        self.entries.push_back(entry);
    }

    /// Returns audit entries in chronological order. If `limit` is `Some(n)`,
    /// returns at most the `n` most recent entries.
    pub fn entries(&self, limit: Option<usize>) -> Vec<AuditEntry> {
        match limit {
            None => self.entries.iter().cloned().collect(),
            Some(0) => Vec::new(),
            Some(n) => {
                let skip = self.entries.len().saturating_sub(n);
                self.entries.iter().skip(skip).cloned().collect()
            }
        }
    }
}

/// Formats a UNIX timestamp (seconds since 1970-01-01T00:00:00Z) as ISO-8601 UTC (`YYYY-MM-DDTHH:MM:SSZ`)
/// using pure integer arithmetic (zero external dependencies).
pub fn format_utc_timestamp(unix_secs: u64) -> String {
    let secs_of_day = unix_secs % 86_400;
    let days = (unix_secs / 86_400) as i64;

    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;

    // Howard Hinnant's civil_from_days algorithm (Gregorian calendar).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365; // [0, 399]
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let year = if m <= 2 { y + 1 } else { y };

    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        year, m, d, hour, minute, second
    )
}

/// Returns the current UTC timestamp formatted as `YYYY-MM-DDTHH:MM:SSZ`.
pub fn now_utc_timestamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format_utc_timestamp(secs)
}

/// Converts a slice of [`AuditEntry`] items into string rows matching [`AUDIT_LOG_COLUMNS`].
pub fn audit_entries_to_rows(entries: &[AuditEntry]) -> Vec<Vec<String>> {
    entries
        .iter()
        .map(|e| {
            vec![
                e.timestamp_utc.clone(),
                e.session_id.to_string(),
                e.action.clone(),
                e.target.clone(),
                e.ok.to_string(),
                e.message.clone(),
            ]
        })
        .collect()
}

/// Parses `SHOW AUDIT LOG [LIMIT n]`.
///
/// Returns:
/// - `Ok(None)` if `sql` is not a `SHOW AUDIT LOG` statement.
/// - `Ok(Some(None))` for `SHOW AUDIT LOG`.
/// - `Ok(Some(Some(n)))` for `SHOW AUDIT LOG LIMIT n`.
/// - `Err(msg)` if `SHOW AUDIT LOG` has invalid trailing syntax or an invalid `LIMIT` value.
pub fn parse_show_audit_log_limit(sql: &str) -> Result<Option<Option<usize>>, String> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    if tokens.len() < 3 {
        return Ok(None);
    }
    if !tokens[0].eq_ignore_ascii_case("SHOW")
        || !tokens[1].eq_ignore_ascii_case("AUDIT")
        || !tokens[2].eq_ignore_ascii_case("LOG")
    {
        return Ok(None);
    }
    if tokens.len() == 3 {
        return Ok(Some(None));
    }
    if tokens.len() == 5 && tokens[3].eq_ignore_ascii_case("LIMIT") {
        let n = tokens[4]
            .parse::<usize>()
            .map_err(|_| format!("Invalid LIMIT value in SHOW AUDIT LOG: '{}'", tokens[4]))?;
        return Ok(Some(Some(n)));
    }
    Err("Syntax error: expected SHOW AUDIT LOG [LIMIT n]".to_string())
}

fn clean_ident(raw: &str) -> String {
    raw.trim()
        .trim_end_matches(['(', ';', ','])
        .trim_matches(|c: char| c == '"' || c == '\'' || c == '`')
        .to_string()
}

/// Classifies a SQL statement for audit logging.
///
/// Returns `Some((action, target))` for DDL, DML, BACKUP, RESTORE, and AUTH/TOKEN statements,
/// and `None` for read-only or non-audited statements (e.g. `SELECT`, `SHOW`, `EXPLAIN`).
pub fn classify_sql_audit(sql: &str) -> Option<(String, String)> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return None;
    }
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let first = tokens.first()?.to_ascii_uppercase();

    match first.as_str() {
        "CREATE" => {
            // Handle CREATE USER / CREATE TOKEN as AUTH, otherwise DDL
            let second = tokens.get(1).map(|s| s.to_ascii_uppercase());
            if matches!(
                second.as_deref(),
                Some("USER") | Some("ROLE") | Some("TOKEN")
            ) {
                let target = extract_target_after_keywords(&tokens, 2, &["IF", "NOT", "EXISTS"]);
                return Some(("AUTH".to_string(), target));
            }
            let target = extract_create_target(&tokens);
            Some(("DDL".to_string(), target))
        }
        "DROP" => {
            let second = tokens.get(1).map(|s| s.to_ascii_uppercase());
            if matches!(
                second.as_deref(),
                Some("USER") | Some("ROLE") | Some("TOKEN")
            ) {
                let target = extract_target_after_keywords(&tokens, 2, &["IF", "EXISTS"]);
                return Some(("AUTH".to_string(), target));
            }
            let target = extract_target_after_keywords(&tokens, 2, &["IF", "EXISTS"]);
            Some(("DDL".to_string(), target))
        }
        "ALTER" => {
            let target = extract_target_after_keywords(&tokens, 2, &[]);
            Some(("DDL".to_string(), target))
        }
        "TRUNCATE" => {
            let target = extract_target_after_keywords(&tokens, 1, &["TABLE"]);
            Some(("DDL".to_string(), target))
        }
        "INSERT" | "REPLACE" | "UPSERT" => {
            let target = extract_insert_target(&tokens);
            Some(("DML".to_string(), target))
        }
        "UPDATE" => {
            let target = tokens.get(1).map(|s| clean_ident(s)).unwrap_or_default();
            Some(("DML".to_string(), target))
        }
        "DELETE" => {
            let target = extract_target_after_keywords(&tokens, 1, &["FROM"]);
            Some(("DML".to_string(), target))
        }
        "BACKUP" => {
            let rest = trimmed[6..].trim().trim_matches('\'').trim_matches('"');
            Some(("BACKUP".to_string(), rest.to_string()))
        }
        "RESTORE" => {
            let target = extract_target_after_keywords(&tokens, 1, &["FROM"]);
            Some(("RESTORE".to_string(), target))
        }
        "AUTH" | "TOKEN" | "GRANT" | "REVOKE" => {
            let target = tokens.get(1).map(|s| clean_ident(s)).unwrap_or_default();
            Some(("AUTH".to_string(), target))
        }
        _ => None,
    }
}

fn extract_create_target(tokens: &[&str]) -> String {
    let mut i = 1;
    // Skip modifiers like UNIQUE, TEMP, TEMPORARY, OR, REPLACE, VECTOR, FTS, FULLTEXT
    while i < tokens.len() {
        let u = tokens[i].to_ascii_uppercase();
        if matches!(
            u.as_str(),
            "UNIQUE" | "TEMP" | "TEMPORARY" | "OR" | "REPLACE" | "VECTOR" | "FTS" | "FULLTEXT"
        ) {
            i += 1;
        } else {
            break;
        }
    }
    // Skip object kind (TABLE, INDEX, VIEW, TRIGGER)
    if i < tokens.len() {
        let u = tokens[i].to_ascii_uppercase();
        if matches!(u.as_str(), "TABLE" | "INDEX" | "VIEW" | "TRIGGER") {
            i += 1;
        }
    }
    extract_target_after_keywords(tokens, i, &["IF", "NOT", "EXISTS"])
}

fn extract_insert_target(tokens: &[&str]) -> String {
    let mut i = 1;
    // Handle INSERT OR REPLACE INTO / INSERT OR IGNORE INTO
    while i < tokens.len() {
        let u = tokens[i].to_ascii_uppercase();
        if matches!(u.as_str(), "OR" | "REPLACE" | "IGNORE" | "INTO") {
            i += 1;
        } else {
            break;
        }
    }
    tokens.get(i).map(|s| clean_ident(s)).unwrap_or_default()
}

fn extract_target_after_keywords(tokens: &[&str], start: usize, skip: &[&str]) -> String {
    let mut i = start;
    while i < tokens.len() {
        let u = tokens[i].to_ascii_uppercase();
        if skip.iter().any(|k| *k == u) {
            i += 1;
        } else {
            break;
        }
    }
    tokens.get(i).map(|s| clean_ident(s)).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_utc_timestamp_known_dates() {
        assert_eq!(format_utc_timestamp(0), "1970-01-01T00:00:00Z");
        assert_eq!(format_utc_timestamp(1_700_000_000), "2023-11-14T22:13:20Z");
        // Leap day 2024-02-29T12:34:56Z
        assert_eq!(format_utc_timestamp(1_709_210_096), "2024-02-29T12:34:56Z");
    }

    #[test]
    fn test_audit_log_ring_buffer_bounds_and_limit() {
        let mut log = AuditLog::new(3);
        for i in 1..=5 {
            log.record(i, "DML", format!("t{}", i), true, format!("msg {}", i));
        }
        assert_eq!(log.len(), 3);
        let all = log.entries(None);
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].target, "t3");
        assert_eq!(all[1].target, "t4");
        assert_eq!(all[2].target, "t5");

        let last2 = log.entries(Some(2));
        assert_eq!(last2.len(), 2);
        assert_eq!(last2[0].target, "t4");
        assert_eq!(last2[1].target, "t5");

        assert!(log.entries(Some(0)).is_empty());
    }

    #[test]
    fn test_classify_sql_audit() {
        assert_eq!(
            classify_sql_audit("CREATE TABLE IF NOT EXISTS users (id INT)"),
            Some(("DDL".into(), "users".into()))
        );
        assert_eq!(
            classify_sql_audit("ALTER TABLE users ADD COLUMN age INT"),
            Some(("DDL".into(), "users".into()))
        );
        assert_eq!(
            classify_sql_audit("DROP TABLE IF EXISTS users"),
            Some(("DDL".into(), "users".into()))
        );
        assert_eq!(
            classify_sql_audit("INSERT INTO users (id) VALUES (1)"),
            Some(("DML".into(), "users".into()))
        );
        assert_eq!(
            classify_sql_audit("UPDATE users SET name = 'a' WHERE id = 1"),
            Some(("DML".into(), "users".into()))
        );
        assert_eq!(
            classify_sql_audit("DELETE FROM users WHERE id = 1"),
            Some(("DML".into(), "users".into()))
        );
        assert_eq!(
            classify_sql_audit("BACKUP 'snap.wal'"),
            Some(("BACKUP".into(), "snap.wal".into()))
        );
        assert_eq!(
            classify_sql_audit("RESTORE FROM 'snap.wal'"),
            Some(("RESTORE".into(), "snap.wal".into()))
        );
        assert_eq!(
            classify_sql_audit("AUTH LOGIN admin"),
            Some(("AUTH".into(), "LOGIN".into()))
        );
        assert_eq!(classify_sql_audit("SELECT * FROM users"), None);
        assert_eq!(classify_sql_audit("SHOW AUDIT LOG LIMIT 10"), None);
    }

    #[test]
    fn test_parse_show_audit_log_limit() {
        assert_eq!(parse_show_audit_log_limit("SHOW AUDIT LOG"), Ok(Some(None)));
        assert_eq!(
            parse_show_audit_log_limit("  show audit log limit 25; "),
            Ok(Some(Some(25)))
        );
        assert_eq!(parse_show_audit_log_limit("SHOW TABLES"), Ok(None));
        assert!(parse_show_audit_log_limit("SHOW AUDIT LOG LIMIT abc").is_err());
        assert!(parse_show_audit_log_limit("SHOW AUDIT LOG FOO").is_err());
    }
}
