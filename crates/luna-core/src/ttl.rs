use std::time::{SystemTime, UNIX_EPOCH};

/// Returns the current Unix timestamp in whole seconds.
pub fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Returns true if a row with expiration timestamp `expires_at` is expired at `now_secs`.
#[inline]
pub fn is_expired(expires_at: u64, now_secs: u64) -> bool {
    now_secs >= expires_at
}

/// Parses optional `@ID=<u64>` and `@EXPIRES=<u64>` prefixes (in either order)
/// preceding an `INSERT INTO ...` statement.
///
/// Returns `(explicit_id, explicit_expires_at, remaining_insert_sql)`.
pub fn parse_insert_prefixes(sql: &str) -> Result<(Option<u64>, Option<u64>, &str), String> {
    let mut cur = sql.trim();
    let mut explicit_id: Option<u64> = None;
    let mut explicit_expires: Option<u64> = None;

    loop {
        let upper = cur.to_ascii_uppercase();
        if upper.starts_with("@ID=") {
            let after = &cur[4..];
            let Some(ws_idx) = after.find(char::is_whitespace) else {
                return Err("Syntax error: invalid @ID prefix".into());
            };
            let parsed = after[..ws_idx]
                .parse::<u64>()
                .map_err(|_| "Syntax error: invalid @ID number".to_string())?;
            explicit_id = Some(parsed);
            cur = after[ws_idx..].trim();
        } else if upper.starts_with("@EXPIRES=") {
            let after = &cur[9..];
            let Some(ws_idx) = after.find(char::is_whitespace) else {
                return Err("Syntax error: invalid @EXPIRES prefix".into());
            };
            let parsed = after[..ws_idx]
                .parse::<u64>()
                .map_err(|_| "Syntax error: invalid @EXPIRES timestamp".to_string())?;
            explicit_expires = Some(parsed);
            cur = after[ws_idx..].trim();
        } else {
            break;
        }
    }

    if (explicit_id.is_some() || explicit_expires.is_some())
        && !cur.to_ascii_uppercase().starts_with("INSERT INTO ")
    {
        return Err("Syntax error: @ID/@EXPIRES must precede INSERT INTO".into());
    }

    Ok((explicit_id, explicit_expires, cur))
}

/// Strips a trailing `TTL <seconds>` clause from an `INSERT` statement (outside quotes and parens).
///
/// Returns `(sql_without_ttl, Some(ttl_seconds))` if present, or `(sql, None)` if absent.
pub fn strip_ttl_clause(sql: &str) -> Result<(&str, Option<u64>), String> {
    let trimmed = sql.trim();
    let bytes = trimmed.as_bytes();
    let upper = trimmed.to_ascii_uppercase();
    let upper_bytes = upper.as_bytes();

    let mut in_sq = false;
    let mut in_dq = false;
    let mut depth = 0i32;
    let mut last_ttl_pos: Option<usize> = None;

    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' && !in_dq {
            in_sq = !in_sq;
        } else if b == b'"' && !in_sq {
            in_dq = !in_dq;
        } else if !in_sq && !in_dq {
            if b == b'(' {
                depth += 1;
            } else if b == b')' {
                depth = (depth - 1).max(0);
            } else if depth == 0 && i + 3 <= upper_bytes.len() && &upper_bytes[i..i + 3] == b"TTL" {
                let left_ok =
                    i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
                let right_ok = i + 3 == bytes.len()
                    || !(bytes[i + 3].is_ascii_alphanumeric() || bytes[i + 3] == b'_');
                if left_ok && right_ok {
                    last_ttl_pos = Some(i);
                }
            }
        }
        i += 1;
    }

    let Some(pos) = last_ttl_pos else {
        return Ok((trimmed, None));
    };

    let before = trimmed[..pos].trim();
    let after = trimmed[pos + 3..].trim();
    if after.is_empty() {
        return Err("Syntax error: expected seconds after TTL".into());
    }
    let ttl_secs = after
        .parse::<u64>()
        .map_err(|_| format!("Syntax error: invalid TTL seconds '{}'", after))?;
    Ok((before, Some(ttl_secs)))
}

/// Formats an `INSERT` statement for WAL persistence with an absolute `@EXPIRES=<unix_ts>` prefix
/// so that replaying the WAL after reopen preserves the exact expiration timestamp.
pub fn format_wal_insert(
    explicit_id: Option<u64>,
    expires_at: Option<u64>,
    insert_sql_without_ttl: &str,
) -> String {
    match (explicit_id, expires_at) {
        (Some(id), Some(exp)) => format!("@ID={} @EXPIRES={} {}", id, exp, insert_sql_without_ttl),
        (Some(id), None) => format!("@ID={} {}", id, insert_sql_without_ttl),
        (None, Some(exp)) => format!("@EXPIRES={} {}", exp, insert_sql_without_ttl),
        (None, None) => insert_sql_without_ttl.to_string(),
    }
}

/// Parses `PRUNE EXPIRED [table]`.
///
/// Returns `None` if the SQL does not start with `PRUNE EXPIRED`.
/// Returns `Some(Ok(None))` for `PRUNE EXPIRED` (all tables).
/// Returns `Some(Ok(Some(table)))` for `PRUNE EXPIRED <table>`.
/// Returns `Some(Err(msg))` on syntax error.
pub fn parse_prune_expired(sql: &str) -> Option<Result<Option<String>, String>> {
    let trimmed = sql.trim();
    let upper = trimmed.to_ascii_uppercase();
    if upper == "PRUNE EXPIRED" {
        return Some(Ok(None));
    }
    if upper.starts_with("PRUNE EXPIRED ") {
        let rest = trimmed["PRUNE EXPIRED ".len()..].trim();
        if rest.is_empty() {
            return Some(Ok(None));
        }
        if rest.contains(char::is_whitespace) {
            return Some(Err("Syntax error: expected PRUNE EXPIRED [table]".into()));
        }
        return Some(Ok(Some(rest.to_string())));
    }
    None
}
