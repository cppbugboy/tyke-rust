//! UTC 时间戳：元数据里的 `timestamp` 字段。
//!
//! 格式与 C++ `utils::GenerateTimestamp()`、Go `common.GenerateTimestamp()` 一致：
//! `YYYY-MM-DDTHH:MM:SS.mmmZ`（UTC，毫秒三位）。不能写成本地时间——时间戳会写进
//! 元数据被另一台机器/另一个时区读取，本地时间不可比。
//!
//! 不引 `chrono`/`time`：只需要"system time → UTC 日历字段"这一件事，
//! 用 Howard Hinnant 的 `civil_from_days` 逆运算（约 30 行）即可，也避免为
//! 一处格式化增加一个 vendored 依赖。

use std::time::{SystemTime, UNIX_EPOCH};

/// 当前时刻的 UTC 时间戳（毫秒精度）。
pub fn now_timestamp() -> String {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    format_timestamp(since_epoch.as_millis() as u64)
}

/// 把"Unix 毫秒"格式化为 `YYYY-MM-DDTHH:MM:SS.mmmZ`。
pub fn format_timestamp(unix_millis: u64) -> String {
    let secs = unix_millis / 1000;
    let millis = unix_millis % 1000;
    let days = (secs / 86_400) as i64;
    let secs_of_day = secs % 86_400;
    let (year, month, day) = civil_from_days(days);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// 1970-01-01 起的天数 → (年, 月, 日)，公历（Howard Hinnant，`civil_from_days`）。
fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
    // 以 0000-03-01 为纪元：4 年 1461 天、100 年 36524 天、400 年 146097 天。
    let z = days_since_epoch + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_and_known_instants() {
        assert_eq!(format_timestamp(0), "1970-01-01T00:00:00.000Z");
        // 闰日：2024-02-29T12:34:56.789Z
        assert_eq!(
            format_timestamp(1_709_210_096_789),
            "2024-02-29T12:34:56.789Z"
        );
        // 2000-01-01（400 年闰规则）与 2100-03-01（非闰）的边界
        assert_eq!(
            format_timestamp(946_684_800_000),
            "2000-01-01T00:00:00.000Z"
        );
        assert_eq!(
            format_timestamp(4_107_542_400_000),
            "2100-03-01T00:00:00.000Z"
        );
    }

    #[test]
    fn now_timestamp_shape_is_iso_utc() {
        let ts = now_timestamp();
        let bytes = ts.as_bytes();
        assert_eq!(bytes.len(), 24, "固定 24 字符：{ts}");
        assert_eq!(bytes[4], b'-');
        assert_eq!(bytes[7], b'-');
        assert_eq!(bytes[10], b'T');
        assert_eq!(bytes[13], b':');
        assert_eq!(bytes[16], b':');
        assert_eq!(bytes[19], b'.');
        assert_eq!(bytes[23], b'Z');
        assert!(ts.starts_with("20"), "年份应为 4 位：{ts}");
        assert!(
            ts[20..23].bytes().all(|b| b.is_ascii_digit()),
            "毫秒应为 3 位数字：{ts}"
        );
    }
}
