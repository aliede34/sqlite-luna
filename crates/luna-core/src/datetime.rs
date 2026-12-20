use std::time::{SystemTime, UNIX_EPOCH};

/// Convert a Gregorian calendar date (year, month 1..=12, day 1..=31) to days since 1970-01-01.
/// Uses Howard Hinnant's civil-to-days algorithm (exact for all proleptic Gregorian dates).
pub fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

/// Convert days since 1970-01-01 to a Gregorian calendar date (year, month 1..=12, day 1..=31).
pub fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year, m as u32, d as u32)
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Format Unix epoch seconds as an ISO-8601 UTC timestamp (`YYYY-MM-DDTHH:MM:SSZ`).
pub fn format_iso8601_utc(epoch_secs: i64) -> String {
    let days = epoch_secs.div_euclid(86_400);
    let secs_of_day = epoch_secs.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        year, month, day, hour, minute, second
    )
}

/// Current Unix epoch time in seconds.
pub fn current_unix_epoch_secs() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_secs() as i64,
        Err(e) => -(e.duration().as_secs() as i64),
    }
}

/// SQL `NOW()`: current UTC time formatted as ISO-8601 (`YYYY-MM-DDTHH:MM:SSZ`).
pub fn now_iso8601() -> String {
    format_iso8601_utc(current_unix_epoch_secs())
}

/// SQL `UNIX_EPOCH()`: current Unix timestamp in seconds as a string.
pub fn unix_epoch_secs() -> String {
    current_unix_epoch_secs().to_string()
}

/// Parse an integer Unix epoch (in seconds) or an ISO-8601 date/timestamp string into Unix epoch seconds.
///
/// Supported formats:
/// - Integer epoch seconds: `"1700000000"`, `"-86400"`, `"0"`
/// - Date only: `"YYYY-MM-DD"` (interpreted as `00:00:00Z`)
/// - Date and time: `"YYYY-MM-DDTHH:MM:SSZ"`, `"YYYY-MM-DD HH:MM:SS"`, `"YYYY-MM-DDTHH:MM:SS"`
/// - Optional fractional seconds (e.g. `.123`) and optional timezone offset (`+HH:MM` / `-HH:MM`).
pub fn parse_timestamp_to_epoch(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }

    if let Ok(epoch) = s.parse::<i64>() {
        return Some(epoch);
    }

    // Expect at least YYYY-MM-DD (10 chars)
    if s.len() < 10 {
        return None;
    }
    let bytes = s.as_bytes();
    if bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }

    let year: i64 = s[0..4].parse().ok()?;
    let month: u32 = s[5..7].parse().ok()?;
    let day: u32 = s[8..10].parse().ok()?;
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return None;
    }

    let mut hour: i64 = 0;
    let mut minute: i64 = 0;
    let mut second: i64 = 0;
    let mut tz_offset_secs: i64 = 0;

    if s.len() > 10 {
        let sep = bytes[10];
        if sep != b'T' && sep != b't' && sep != b' ' {
            return None;
        }
        let time_part = &s[11..];
        if time_part.len() < 8 {
            return None;
        }
        let tb = time_part.as_bytes();
        if tb[2] != b':' || tb[5] != b':' {
            return None;
        }
        hour = time_part[0..2].parse().ok()?;
        minute = time_part[3..5].parse().ok()?;
        second = time_part[6..8].parse().ok()?;
        if !(0..=23).contains(&hour) || !(0..=59).contains(&minute) || !(0..=59).contains(&second) {
            return None;
        }

        let mut rest = &time_part[8..];
        // Optional fractional seconds (.digits)
        if let Some(after_dot) = rest.strip_prefix('.') {
            let frac_len = after_dot
                .bytes()
                .take_while(|b| b.is_ascii_digit())
                .count();
            if frac_len == 0 {
                return None;
            }
            rest = &after_dot[frac_len..];
        }

        // Optional timezone suffix: 'Z'/'z' or +HH:MM / -HH:MM
        if !rest.is_empty() && rest != "Z" && rest != "z" {
            let rb = rest.as_bytes();
            let sign: i64 = match rb[0] {
                b'+' => 1,
                b'-' => -1,
                _ => return None,
            };
            let tz = &rest[1..];
            let (tz_h, tz_m): (i64, i64) = if tz.len() == 5 && tz.as_bytes()[2] == b':' {
                (tz[0..2].parse().ok()?, tz[3..5].parse().ok()?)
            } else if tz.len() == 4 {
                (tz[0..2].parse().ok()?, tz[2..4].parse().ok()?)
            } else {
                return None;
            };
            if !(0..=23).contains(&tz_h) || !(0..=59).contains(&tz_m) {
                return None;
            }
            tz_offset_secs = sign * (tz_h * 3600 + tz_m * 60);
        }
    }

    let days = days_from_civil(year, month, day);
    let epoch = days
        .checked_mul(86_400)?
        .checked_add(hour * 3600 + minute * 60 + second)?
        .checked_sub(tz_offset_secs)?;
    Some(epoch)
}

/// SQL `DATE_ADD(ts_or_epoch, seconds)`: adds `seconds` to a timestamp or Unix epoch
/// and returns the resulting ISO-8601 UTC timestamp string.
pub fn date_add(ts_or_epoch: &str, seconds_str: &str) -> String {
    let Some(base) = parse_timestamp_to_epoch(ts_or_epoch) else {
        return String::new();
    };
    let delta: i64 = match seconds_str.trim().parse::<i64>() {
        Ok(n) => n,
        Err(_) => match seconds_str.trim().parse::<f64>() {
            Ok(f) if f.is_finite() => f.trunc() as i64,
            _ => return String::new(),
        },
    };
    format_iso8601_utc(base.saturating_add(delta))
}

/// SQL `DATE_DIFF(ts1, ts2)`: returns the difference in seconds (`ts1 - ts2`) as a string.
pub fn date_diff(ts1: &str, ts2: &str) -> String {
    let (Some(e1), Some(e2)) = (parse_timestamp_to_epoch(ts1), parse_timestamp_to_epoch(ts2)) else {
        return String::new();
    };
    e1.saturating_sub(e2).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_civil_epoch_roundtrip() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(format_iso8601_utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(format_iso8601_utc(86_400), "1970-01-02T00:00:00Z");
        assert_eq!(format_iso8601_utc(-86_400), "1969-12-31T00:00:00Z");
        assert_eq!(format_iso8601_utc(1_700_000_000), "2023-11-14T22:13:20Z");
        // Leap day
        let leap = parse_timestamp_to_epoch("2024-02-29T12:30:45Z").unwrap();
        assert_eq!(format_iso8601_utc(leap), "2024-02-29T12:30:45Z");
        // Non-leap year Feb 29 rejected
        assert!(parse_timestamp_to_epoch("2023-02-29T00:00:00Z").is_none());
    }

    #[test]
    fn test_parse_formats() {
        assert_eq!(parse_timestamp_to_epoch("0"), Some(0));
        assert_eq!(parse_timestamp_to_epoch("1700000000"), Some(1_700_000_000));
        assert_eq!(
            parse_timestamp_to_epoch("2023-11-14T22:13:20Z"),
            Some(1_700_000_000)
        );
        assert_eq!(
            parse_timestamp_to_epoch("2023-11-14 22:13:20"),
            Some(1_700_000_000)
        );
        assert_eq!(
            parse_timestamp_to_epoch("2023-11-14T22:13:20.456Z"),
            Some(1_700_000_000)
        );
        assert_eq!(
            parse_timestamp_to_epoch("2023-11-15T00:13:20+02:00"),
            Some(1_700_000_000)
        );
        assert_eq!(
            parse_timestamp_to_epoch("1970-01-02"),
            Some(86_400)
        );
        assert!(parse_timestamp_to_epoch("not-a-date").is_none());
    }

    #[test]
    fn test_now_and_unix_epoch() {
        let n = now_iso8601();
        assert_eq!(n.len(), 20);
        assert!(n.ends_with('Z'));
        let parsed = parse_timestamp_to_epoch(&n).unwrap();
        let ep: i64 = unix_epoch_secs().parse().unwrap();
        assert!((ep - parsed).abs() <= 2);
    }

    #[test]
    fn test_date_add_and_diff() {
        assert_eq!(
            date_add("2024-01-01T00:00:00Z", "3600"),
            "2024-01-01T01:00:00Z"
        );
        assert_eq!(
            date_add("2024-01-01T00:00:00Z", "-60"),
            "2023-12-31T23:59:00Z"
        );
        assert_eq!(date_add("0", "86400"), "1970-01-02T00:00:00Z");
        assert_eq!(
            date_diff("2024-01-02T00:00:00Z", "2024-01-01T00:00:00Z"),
            "86400"
        );
        assert_eq!(
            date_diff("2024-01-01T00:00:00Z", "2024-01-02T00:00:00Z"),
            "-86400"
        );
        assert_eq!(date_diff("1700000000", "2023-11-14T22:13:20Z"), "0");
    }
}
