//! Minimal, zero-dependency JSON parser, serializer, and SQL scalar functions
//! (`JSON_EXTRACT`, `JSON_SET`, `JSON_KEYS`) for luna-core.

#[derive(Debug, Clone, PartialEq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<JsonValue>),
    Object(Vec<(String, JsonValue)>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathSegment {
    Key(String),
    Index(usize),
}

impl JsonValue {
    pub fn to_json_string(&self) -> String {
        let mut out = String::new();
        self.write_json(&mut out);
        out
    }

    fn write_json(&self, out: &mut String) {
        match self {
            JsonValue::Null => out.push_str("null"),
            JsonValue::Bool(true) => out.push_str("true"),
            JsonValue::Bool(false) => out.push_str("false"),
            JsonValue::Number(n) => out.push_str(n),
            JsonValue::String(s) => write_escaped_string(s, out),
            JsonValue::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write_json(out);
                }
                out.push(']');
            }
            JsonValue::Object(pairs) => {
                out.push('{');
                for (i, (k, v)) in pairs.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_escaped_string(k, out);
                    out.push(':');
                    v.write_json(out);
                }
                out.push('}');
            }
        }
    }
}

fn write_escaped_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            bytes: input.as_bytes(),
            pos: 0,
        }
    }

    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len() {
            match self.bytes[self.pos] {
                b' ' | b'\t' | b'\n' | b'\r' => self.pos += 1,
                _ => break,
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn parse_value(&mut self) -> Result<JsonValue, String> {
        self.skip_ws();
        match self.peek() {
            Some(b'n') => self.parse_null(),
            Some(b't') | Some(b'f') => self.parse_bool(),
            Some(b'"') => self.parse_string().map(JsonValue::String),
            Some(b'[') => self.parse_array(),
            Some(b'{') => self.parse_object(),
            Some(b'-') | Some(b'0'..=b'9') => self.parse_number(),
            Some(c) => Err(format!(
                "Unexpected character '{}' at pos {}",
                c as char, self.pos
            )),
            None => Err("Unexpected end of JSON input".to_string()),
        }
    }

    fn parse_null(&mut self) -> Result<JsonValue, String> {
        if self.bytes[self.pos..].starts_with(b"null") {
            self.pos += 4;
            Ok(JsonValue::Null)
        } else {
            Err(format!("Invalid token at pos {}", self.pos))
        }
    }

    fn parse_bool(&mut self) -> Result<JsonValue, String> {
        if self.bytes[self.pos..].starts_with(b"true") {
            self.pos += 4;
            Ok(JsonValue::Bool(true))
        } else if self.bytes[self.pos..].starts_with(b"false") {
            self.pos += 5;
            Ok(JsonValue::Bool(false))
        } else {
            Err(format!("Invalid boolean at pos {}", self.pos))
        }
    }

    fn parse_number(&mut self) -> Result<JsonValue, String> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(format!("Invalid number at pos {}", self.pos)),
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(format!("Invalid fraction in number at pos {}", self.pos));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e') | Some(b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+') | Some(b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(format!("Invalid exponent in number at pos {}", self.pos));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        let s = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| "Invalid UTF-8 in number".to_string())?;
        Ok(JsonValue::Number(s.to_string()))
    }

    fn parse_string(&mut self) -> Result<String, String> {
        if self.peek() != Some(b'"') {
            return Err(format!("Expected '\"' at pos {}", self.pos));
        }
        self.pos += 1;
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'"' {
                self.pos += 1;
                return Ok(out);
            }
            if b == b'\\' {
                self.pos += 1;
                if self.pos >= self.bytes.len() {
                    return Err("Unterminated escape sequence".to_string());
                }
                match self.bytes[self.pos] {
                    b'"' => {
                        out.push('"');
                        self.pos += 1;
                    }
                    b'\\' => {
                        out.push('\\');
                        self.pos += 1;
                    }
                    b'/' => {
                        out.push('/');
                        self.pos += 1;
                    }
                    b'b' => {
                        out.push('\x08');
                        self.pos += 1;
                    }
                    b'f' => {
                        out.push('\x0c');
                        self.pos += 1;
                    }
                    b'n' => {
                        out.push('\n');
                        self.pos += 1;
                    }
                    b'r' => {
                        out.push('\r');
                        self.pos += 1;
                    }
                    b't' => {
                        out.push('\t');
                        self.pos += 1;
                    }
                    b'u' => {
                        self.pos += 1;
                        let code = self.parse_hex4()?;
                        if let Some(ch) = char::from_u32(code as u32) {
                            out.push(ch);
                        } else {
                            out.push('\u{FFFD}');
                        }
                    }
                    other => {
                        return Err(format!("Invalid escape '\\{}'", other as char));
                    }
                }
            } else if b < 0x20 {
                return Err(format!("Unescaped control char at pos {}", self.pos));
            } else {
                // Decode UTF-8 char
                let rest = std::str::from_utf8(&self.bytes[self.pos..])
                    .map_err(|_| "Invalid UTF-8 in string".to_string())?;
                let ch = rest.chars().next().unwrap();
                out.push(ch);
                self.pos += ch.len_utf8();
            }
        }
        Err("Unterminated string".to_string())
    }

    fn parse_hex4(&mut self) -> Result<u16, String> {
        if self.pos + 4 > self.bytes.len() {
            return Err("Incomplete \\u escape".to_string());
        }
        let hex = std::str::from_utf8(&self.bytes[self.pos..self.pos + 4])
            .map_err(|_| "Invalid UTF-8 in \\u escape".to_string())?;
        let val = u16::from_str_radix(hex, 16)
            .map_err(|_| format!("Invalid hex in \\u escape: {}", hex))?;
        self.pos += 4;
        Ok(val)
    }

    fn parse_array(&mut self) -> Result<JsonValue, String> {
        self.pos += 1; // '['
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonValue::Array(items));
        }
        loop {
            let v = self.parse_value()?;
            items.push(v);
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b']') => {
                    self.pos += 1;
                    return Ok(JsonValue::Array(items));
                }
                _ => return Err(format!("Expected ',' or ']' at pos {}", self.pos)),
            }
        }
    }

    fn parse_object(&mut self) -> Result<JsonValue, String> {
        self.pos += 1; // '{'
        let mut pairs = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonValue::Object(pairs));
        }
        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(format!("Expected ':' at pos {}", self.pos));
            }
            self.pos += 1;
            let val = self.parse_value()?;
            pairs.push((key, val));
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(JsonValue::Object(pairs));
                }
                _ => return Err(format!("Expected ',' or '}}' at pos {}", self.pos)),
            }
        }
    }
}

pub fn parse_json(input: &str) -> Result<JsonValue, String> {
    let mut parser = Parser::new(input);
    let val = parser.parse_value()?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(format!("Trailing characters at pos {}", parser.pos));
    }
    Ok(val)
}

/// Parse a JSON path such as `'name'`, `'$.name'`, `'user.age'`, `'$.items[0].title'`, `'$[1]'`.
pub fn parse_path(path: &str) -> Vec<PathSegment> {
    let mut s = path.trim();
    if let Some(rest) = s.strip_prefix('$') {
        s = rest;
        if let Some(rest2) = s.strip_prefix('.') {
            s = rest2;
        }
    }
    if s.is_empty() {
        return Vec::new();
    }

    let mut segments = Vec::new();
    let mut cur = String::new();
    let chars: Vec<char> = s.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '.' => {
                if !cur.is_empty() {
                    segments.push(PathSegment::Key(std::mem::take(&mut cur)));
                }
                i += 1;
            }
            '[' => {
                if !cur.is_empty() {
                    segments.push(PathSegment::Key(std::mem::take(&mut cur)));
                }
                i += 1;
                let mut idx_str = String::new();
                while i < chars.len() && chars[i] != ']' {
                    idx_str.push(chars[i]);
                    i += 1;
                }
                if i < chars.len() && chars[i] == ']' {
                    i += 1;
                }
                if let Ok(idx) = idx_str.trim().parse::<usize>() {
                    segments.push(PathSegment::Index(idx));
                }
            }
            ch => {
                cur.push(ch);
                i += 1;
            }
        }
    }
    if !cur.is_empty() {
        segments.push(PathSegment::Key(cur));
    }
    segments
}

/// `JSON_EXTRACT(json_str, path)` -> extracts scalar text or JSON representation;
/// returns `""` if JSON is invalid or path is not found or value is `null`.
pub fn json_extract(json_str: &str, path: &str) -> String {
    let Ok(root) = parse_json(json_str) else {
        return String::new();
    };
    let segments = parse_path(path);
    let mut current = &root;
    for seg in &segments {
        match (current, seg) {
            (JsonValue::Object(pairs), PathSegment::Key(k)) => {
                if let Some((_, v)) = pairs.iter().find(|(key, _)| key == k) {
                    current = v;
                } else {
                    return String::new();
                }
            }
            (JsonValue::Array(items), PathSegment::Index(idx)) => {
                if let Some(v) = items.get(*idx) {
                    current = v;
                } else {
                    return String::new();
                }
            }
            _ => return String::new(),
        }
    }
    match current {
        JsonValue::Null => String::new(),
        JsonValue::String(s) => s.clone(),
        JsonValue::Bool(b) => b.to_string(),
        JsonValue::Number(n) => n.clone(),
        JsonValue::Array(_) | JsonValue::Object(_) => current.to_json_string(),
    }
}

fn parse_json_or_string(val_str: &str) -> JsonValue {
    match parse_json(val_str) {
        Ok(v) => v,
        Err(_) => JsonValue::String(val_str.to_string()),
    }
}

fn set_at_path(current: &mut JsonValue, segments: &[PathSegment], new_val: JsonValue) {
    let Some((first, rest)) = segments.split_first() else {
        *current = new_val;
        return;
    };
    match first {
        PathSegment::Key(k) => {
            if !matches!(current, JsonValue::Object(_)) {
                *current = JsonValue::Object(Vec::new());
            }
            if let JsonValue::Object(pairs) = current {
                if let Some((_, v)) = pairs.iter_mut().find(|(key, _)| key == k) {
                    set_at_path(v, rest, new_val);
                } else if rest.is_empty() {
                    pairs.push((k.clone(), new_val));
                } else {
                    let mut child = match rest[0] {
                        PathSegment::Key(_) => JsonValue::Object(Vec::new()),
                        PathSegment::Index(_) => JsonValue::Array(Vec::new()),
                    };
                    set_at_path(&mut child, rest, new_val);
                    pairs.push((k.clone(), child));
                }
            }
        }
        PathSegment::Index(idx) => {
            if let JsonValue::Array(items) = current {
                if *idx < items.len() {
                    set_at_path(&mut items[*idx], rest, new_val);
                } else if *idx == items.len() {
                    if rest.is_empty() {
                        items.push(new_val);
                    } else {
                        let mut child = match rest[0] {
                            PathSegment::Key(_) => JsonValue::Object(Vec::new()),
                            PathSegment::Index(_) => JsonValue::Array(Vec::new()),
                        };
                        set_at_path(&mut child, rest, new_val);
                        items.push(child);
                    }
                }
            }
        }
    }
}

/// `JSON_SET(json_str, path, val_str)` -> sets or inserts the value at `path` and returns compact JSON.
pub fn json_set(json_str: &str, path: &str, val_str: &str) -> String {
    let mut root = if json_str.trim().is_empty() {
        JsonValue::Object(Vec::new())
    } else {
        match parse_json(json_str) {
            Ok(v) => v,
            Err(_) => return json_str.to_string(),
        }
    };
    let segments = parse_path(path);
    let new_val = parse_json_or_string(val_str);
    set_at_path(&mut root, &segments, new_val);
    root.to_json_string()
}

/// `JSON_KEYS(json_str)` -> returns a JSON array of top-level object keys, or `""` if not a JSON object.
pub fn json_keys(json_str: &str) -> String {
    let Ok(JsonValue::Object(pairs)) = parse_json(json_str) else {
        return String::new();
    };
    let keys = pairs
        .into_iter()
        .map(|(k, _)| JsonValue::String(k))
        .collect();
    JsonValue::Array(keys).to_json_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_json_extract_basic_and_nested() {
        let doc = r#"{"name":"Alice","age":30,"active":true,"meta":{"role":"admin"},"tags":["rust","db"]}"#;
        assert_eq!(json_extract(doc, "name"), "Alice");
        assert_eq!(json_extract(doc, "$.name"), "Alice");
        assert_eq!(json_extract(doc, "age"), "30");
        assert_eq!(json_extract(doc, "active"), "true");
        assert_eq!(json_extract(doc, "meta.role"), "admin");
        assert_eq!(json_extract(doc, "$.meta.role"), "admin");
        assert_eq!(json_extract(doc, "$.tags[1]"), "db");
        assert_eq!(json_extract(doc, "missing"), "");
        assert_eq!(json_extract("not json", "name"), "");
    }

    #[test]
    fn test_json_set_insert_and_update() {
        let doc = r#"{"name":"Alice","age":30}"#;
        let updated = json_set(doc, "age", "31");
        assert_eq!(updated, r#"{"name":"Alice","age":31}"#);
        let added = json_set(&updated, "city", "Istanbul");
        assert_eq!(added, r#"{"name":"Alice","age":31,"city":"Istanbul"}"#);
        let nested = json_set(&added, "$.meta.level", "5");
        assert_eq!(json_extract(&nested, "$.meta.level"), "5");
    }

    #[test]
    fn test_json_keys() {
        let doc = r#"{"a":1,"b":"two","c":true}"#;
        assert_eq!(json_keys(doc), r#"["a","b","c"]"#);
        assert_eq!(json_keys("{}"), "[]");
        assert_eq!(json_keys("[1,2,3]"), "");
        assert_eq!(json_keys("invalid"), "");
    }
}
