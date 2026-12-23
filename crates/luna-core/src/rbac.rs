use std::collections::hash_map::RandomState;
use std::collections::BTreeMap;
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static TOKEN_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Access control role assigned to an authentication token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    Admin,
    ReadWrite,
    ReadOnly,
}

impl Role {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "admin" => Ok(Role::Admin),
            "readwrite" | "read_write" | "rw" => Ok(Role::ReadWrite),
            "readonly" | "read_only" | "ro" => Ok(Role::ReadOnly),
            other => Err(format!(
                "Invalid role '{}'. Expected one of: admin, readwrite, readonly",
                other
            )),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Role::Admin => "admin",
            Role::ReadWrite => "readwrite",
            Role::ReadOnly => "readonly",
        }
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Stored metadata and secret for an issued token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenRecord {
    pub name: String,
    pub token: String,
    pub role: Role,
    pub created_at: u64,
}

impl TokenRecord {
    /// Returns a masked representation of the token safe for display in `SHOW TOKENS`.
    pub fn masked_token(&self) -> String {
        mask_token(&self.token)
    }
}

/// Masks a token string so only its prefix and last 4 characters are visible.
pub fn mask_token(token: &str) -> String {
    let chars: Vec<char> = token.chars().collect();
    if chars.len() <= 12 {
        return "***".to_string();
    }
    let prefix: String = chars[..9].iter().collect();
    let suffix: String = chars[chars.len() - 4..].iter().collect();
    format!("{}...{}", prefix, suffix)
}

/// Constant-time byte slice comparison to prevent timing side-channels.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Generates a random `luna_<32 hex chars>` token using std-only entropy.
fn generate_token_secret() -> String {
    let mut bytes = [0u8; 16];
    let filled = {
        #[cfg(unix)]
        {
            use std::fs::File;
            use std::io::Read;
            if let Ok(mut f) = File::open("/dev/urandom") {
                if f.read_exact(&mut bytes).is_ok() {
                    true
                } else {
                    false
                }
            } else {
                false
            }
        }
        #[cfg(not(unix))]
        {
            false
        }
    };

    if !filled {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let seq = TOKEN_COUNTER.fetch_add(1, Ordering::Relaxed);
        let s1 = RandomState::new();
        let mut h1 = s1.build_hasher();
        h1.write_u128(now);
        h1.write_u64(seq);
        let part1 = h1.finish().to_le_bytes();

        let s2 = RandomState::new();
        let mut h2 = s2.build_hasher();
        h2.write_u64(seq.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        h2.write_u128(now.rotate_left(17));
        let part2 = h2.finish().to_le_bytes();

        bytes[..8].copy_from_slice(&part1);
        bytes[8..].copy_from_slice(&part2);
    }

    let mut hex = String::with_capacity(5 + 32);
    hex.push_str("luna_");
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{:02x}", b);
    }
    hex
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn validate_token_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("Token name cannot be empty".to_string());
    }
    if name.len() > 64 {
        return Err("Token name cannot exceed 64 characters".to_string());
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.')
    {
        return Err(format!(
            "Invalid token name '{}': only ASCII alphanumeric, '_', '-', and '.' are allowed",
            name
        ));
    }
    Ok(())
}

/// In-memory RBAC token registry.
#[derive(Debug, Default, Clone)]
pub struct TokenStore {
    tokens: BTreeMap<String, TokenRecord>,
}

impl TokenStore {
    pub fn new() -> Self {
        Self {
            tokens: BTreeMap::new(),
        }
    }

    pub fn create_token(&mut self, name: &str, role: Role) -> Result<TokenRecord, String> {
        validate_token_name(name)?;
        if self.tokens.contains_key(name) {
            return Err(format!("Token '{}' already exists", name));
        }
        let rec = TokenRecord {
            name: name.to_string(),
            token: generate_token_secret(),
            role,
            created_at: unix_now_secs(),
        };
        self.tokens.insert(name.to_string(), rec.clone());
        Ok(rec)
    }

    pub fn revoke_token(&mut self, name: &str) -> Result<TokenRecord, String> {
        self.tokens
            .remove(name)
            .ok_or_else(|| format!("Token '{}' not found", name))
    }

    pub fn list_tokens(&self) -> Vec<&TokenRecord> {
        self.tokens.values().collect()
    }

    pub fn authenticate(&self, raw_token: &str) -> Option<&TokenRecord> {
        let raw_bytes = raw_token.as_bytes();
        let mut matched = None;
        for rec in self.tokens.values() {
            if constant_time_eq(rec.token.as_bytes(), raw_bytes) {
                matched = Some(rec);
            }
        }
        matched
    }

    pub fn role_for_token(&self, raw_token: &str) -> Option<Role> {
        self.authenticate(raw_token).map(|r| r.role)
    }
}

/// Parsed RBAC SQL command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RbacCommand {
    CreateToken { name: String, role: Role },
    RevokeToken { name: String },
    ShowTokens,
}

fn unquote_ident(s: &str) -> &str {
    let s = s.trim();
    if s.len() >= 2
        && ((s.starts_with('\'') && s.ends_with('\''))
            || (s.starts_with('"') && s.ends_with('"'))
            || (s.starts_with('`') && s.ends_with('`')))
    {
        &s[1..s.len() - 1]
    } else {
        s
    }
}

/// Parses `CREATE TOKEN <name> ROLE admin|readwrite|readonly`, `REVOKE TOKEN <name>`,
/// and `SHOW TOKENS`. Returns `None` if `sql` is not an RBAC statement.
pub fn parse_rbac_command(sql: &str) -> Option<Result<RbacCommand, String>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    if tokens.len() < 2 {
        return None;
    }
    let w0 = tokens[0].to_ascii_uppercase();
    let w1 = tokens[1].to_ascii_uppercase();

    if w0 == "SHOW" && w1 == "TOKENS" {
        if tokens.len() != 2 {
            return Some(Err("Usage: SHOW TOKENS".to_string()));
        }
        return Some(Ok(RbacCommand::ShowTokens));
    }

    if w0 == "CREATE" && w1 == "TOKEN" {
        if tokens.len() != 5 || !tokens[3].eq_ignore_ascii_case("ROLE") {
            return Some(Err(
                "Usage: CREATE TOKEN <name> ROLE admin|readwrite|readonly".to_string(),
            ));
        }
        let name = unquote_ident(tokens[2]).to_string();
        let role_str = unquote_ident(tokens[4]);
        let role = match Role::parse(role_str) {
            Ok(r) => r,
            Err(e) => return Some(Err(e)),
        };
        return Some(Ok(RbacCommand::CreateToken { name, role }));
    }

    if w0 == "REVOKE" && w1 == "TOKEN" {
        if tokens.len() != 3 {
            return Some(Err("Usage: REVOKE TOKEN <name>".to_string()));
        }
        let name = unquote_ident(tokens[2]).to_string();
        return Some(Ok(RbacCommand::RevokeToken { name }));
    }

    None
}

/// Executes a parsed RBAC command against `TokenStore`, returning
/// `(ok, columns, rows, message)`.
pub fn execute_rbac_command(
    store: &mut TokenStore,
    cmd: RbacCommand,
) -> (bool, Vec<String>, Vec<Vec<String>>, String) {
    match cmd {
        RbacCommand::CreateToken { name, role } => match store.create_token(&name, role) {
            Ok(rec) => (
                true,
                vec!["name".into(), "role".into(), "token".into()],
                vec![vec![
                    rec.name.clone(),
                    rec.role.as_str().to_string(),
                    rec.token.clone(),
                ]],
                format!(
                    "Token '{}' created with role '{}'.",
                    rec.name,
                    rec.role.as_str()
                ),
            ),
            Err(e) => (false, vec![], vec![], e),
        },
        RbacCommand::RevokeToken { name } => match store.revoke_token(&name) {
            Ok(rec) => (
                true,
                vec![],
                vec![],
                format!("Token '{}' revoked.", rec.name),
            ),
            Err(e) => (false, vec![], vec![], e),
        },
        RbacCommand::ShowTokens => {
            let rows: Vec<Vec<String>> = store
                .list_tokens()
                .into_iter()
                .map(|rec| {
                    vec![
                        rec.name.clone(),
                        rec.role.as_str().to_string(),
                        rec.masked_token(),
                    ]
                })
                .collect();
            let count = rows.len();
            (
                true,
                vec!["name".into(), "role".into(), "token".into()],
                rows,
                format!("{} token(s) returned.", count),
            )
        }
    }
}

/// Strips leading whitespace and SQL comments (`-- ...` and `/* ... */`).
fn strip_leading_sql_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("--") {
            match rest.find('\n') {
                Some(idx) => s = &rest[idx + 1..],
                None => return "",
            }
        } else if let Some(rest) = s.strip_prefix("/*") {
            match rest.find("*/") {
                Some(idx) => s = &rest[idx + 2..],
                None => return "",
            }
        } else {
            return s;
        }
    }
}

/// Splits a SQL string on top-level semicolons outside quotes.
fn split_statements_for_rbac(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_sq = false;
    let mut in_dq = false;
    let mut escaped = false;

    for ch in sql.chars() {
        if escaped {
            cur.push(ch);
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_sq || in_dq => {
                escaped = true;
                cur.push(ch);
            }
            '\'' if !in_dq => {
                in_sq = !in_sq;
                cur.push(ch);
            }
            '"' if !in_sq => {
                in_dq = !in_dq;
                cur.push(ch);
            }
            ';' if !in_sq && !in_dq => {
                let t = cur.trim();
                if !t.is_empty() {
                    out.push(t.to_string());
                }
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    let t = cur.trim();
    if !t.is_empty() {
        out.push(t.to_string());
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SqlAccessLevel {
    Read,
    WriteDml,
    Admin,
}

fn classify_single_statement(stmt: &str) -> SqlAccessLevel {
    let cleaned = strip_leading_sql_comments(stmt);
    let mut words = cleaned.split_whitespace();
    let Some(first) = words.next() else {
        return SqlAccessLevel::Read;
    };
    let w0 = first.to_ascii_uppercase();
    let w1 = words.next().map(|w| w.to_ascii_uppercase());

    match w0.as_str() {
        "SELECT" | "EXPLAIN" | "DESCRIBE" | "DESC" | "VERIFY" => SqlAccessLevel::Read,
        "SHOW" => {
            if w1.as_deref() == Some("TOKENS") {
                SqlAccessLevel::Admin
            } else {
                SqlAccessLevel::Read
            }
        }
        "WITH" => {
            // CTEs can wrap SELECT or DML; check for top-level DML keywords after CTE.
            let upper = cleaned.to_ascii_uppercase();
            if upper.contains(" INSERT ")
                || upper.contains(" UPDATE ")
                || upper.contains(" DELETE ")
            {
                SqlAccessLevel::WriteDml
            } else {
                SqlAccessLevel::Read
            }
        }
        "INSERT" | "UPDATE" | "DELETE" | "REPLACE" | "UPSERT" | "BEGIN" | "COMMIT" | "ROLLBACK"
        | "SAVEPOINT" | "RELEASE" | "PREPARE" | "EXECUTE" | "DEALLOCATE" => {
            SqlAccessLevel::WriteDml
        }
        _ => SqlAccessLevel::Admin,
    }
}

/// Role enforcement helper:
/// - `Role::Admin`: can execute all SQL statements (reads, DML, DDL, token management).
/// - `Role::ReadWrite`: can execute reads and DML (`INSERT`, `UPDATE`, `DELETE`, transactions).
/// - `Role::ReadOnly`: can only execute read queries (`SELECT`, `EXPLAIN`, `SHOW TABLES`, etc.).
pub fn can_execute_sql(role: Role, sql: &str) -> bool {
    if role == Role::Admin {
        return true;
    }
    let stmts = split_statements_for_rbac(sql);
    if stmts.is_empty() {
        return false;
    }
    for stmt in &stmts {
        let level = classify_single_statement(stmt);
        match (role, level) {
            (Role::Admin, _) => {}
            (Role::ReadWrite, SqlAccessLevel::Read | SqlAccessLevel::WriteDml) => {}
            (Role::ReadOnly, SqlAccessLevel::Read) => {}
            _ => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_token_lifecycle_and_masking() {
        let mut store = TokenStore::new();
        let admin = store.create_token("ops", Role::Admin).unwrap();
        assert!(admin.token.starts_with("luna_"));
        assert_eq!(admin.token.len(), 37);
        assert_eq!(admin.role, Role::Admin);

        let masked = admin.masked_token();
        assert!(masked.starts_with("luna_"));
        assert!(masked.contains("..."));
        assert_ne!(masked, admin.token);

        assert_eq!(store.role_for_token(&admin.token), Some(Role::Admin));
        assert_eq!(store.role_for_token("luna_invalid"), None);

        // Duplicate name rejected
        assert!(store.create_token("ops", Role::ReadOnly).is_err());

        // Revoke removes token
        store.revoke_token("ops").unwrap();
        assert_eq!(store.role_for_token(&admin.token), None);
        assert!(store.revoke_token("ops").is_err());
    }

    #[test]
    fn test_can_execute_sql_roles() {
        // Admin can run everything
        assert!(can_execute_sql(Role::Admin, "SELECT * FROM users"));
        assert!(can_execute_sql(Role::Admin, "INSERT INTO users VALUES (1)"));
        assert!(can_execute_sql(Role::Admin, "DROP TABLE users"));
        assert!(can_execute_sql(
            Role::Admin,
            "CREATE TOKEN app ROLE readwrite"
        ));
        assert!(can_execute_sql(Role::Admin, "SHOW TOKENS"));

        // ReadWrite can run reads + DML, but not DDL or token management
        assert!(can_execute_sql(Role::ReadWrite, "SELECT * FROM users"));
        assert!(can_execute_sql(Role::ReadWrite, "SHOW TABLES"));
        assert!(can_execute_sql(
            Role::ReadWrite,
            "INSERT INTO users (name) VALUES ('alice')"
        ));
        assert!(can_execute_sql(
            Role::ReadWrite,
            "UPDATE users SET name = 'bob' WHERE id = 1"
        ));
        assert!(can_execute_sql(
            Role::ReadWrite,
            "DELETE FROM users WHERE id = 1"
        ));
        assert!(!can_execute_sql(
            Role::ReadWrite,
            "CREATE TABLE hack (x TEXT)"
        ));
        assert!(!can_execute_sql(Role::ReadWrite, "DROP TABLE users"));
        assert!(!can_execute_sql(
            Role::ReadWrite,
            "CREATE TOKEN t ROLE admin"
        ));
        assert!(!can_execute_sql(Role::ReadWrite, "REVOKE TOKEN t"));
        assert!(!can_execute_sql(Role::ReadWrite, "SHOW TOKENS"));

        // ReadOnly can only run reads
        assert!(can_execute_sql(Role::ReadOnly, "SELECT * FROM users"));
        assert!(can_execute_sql(Role::ReadOnly, "-- comment\nSELECT 1"));
        assert!(can_execute_sql(
            Role::ReadOnly,
            "EXPLAIN SELECT * FROM users"
        ));
        assert!(can_execute_sql(Role::ReadOnly, "SHOW TABLES"));
        assert!(!can_execute_sql(
            Role::ReadOnly,
            "INSERT INTO users VALUES ('a')"
        ));
        assert!(!can_execute_sql(
            Role::ReadOnly,
            "UPDATE users SET name = 'b'"
        ));
        assert!(!can_execute_sql(Role::ReadOnly, "DELETE FROM users"));
        assert!(!can_execute_sql(Role::ReadOnly, "DROP TABLE users"));
        assert!(!can_execute_sql(Role::ReadOnly, "SHOW TOKENS"));
        // Multi-statement smuggling blocked
        assert!(!can_execute_sql(
            Role::ReadOnly,
            "SELECT 1; DELETE FROM users"
        ));
        assert!(!can_execute_sql(
            Role::ReadWrite,
            "INSERT INTO t VALUES (1); DROP TABLE t"
        ));
    }
}
