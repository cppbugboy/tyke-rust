//! 元数据段：JSON 对象 ↔ 字节。
//!
//! ## 为什么用"动态 map"而不是结构体
//!
//! 协议层的元数据是**任意键值集合**：C++ 用 `nlohmann::json`、Go 用
//! `map[string]JsonValueHolder`，两侧都保留**未知键**（前向兼容：新版本加到
//! 新字段，老版本不认识也必须原样透传）。具体字段（`module`/`route`/
//! `msg_uuid`/`status`/…）属于**业务层**的 schema，由 `tyke-core` 决定写哪些键，
//! 协议层只负责"把这张表序列化成 JSON、再解析回来"。
//!
//! ## 字节一致性（跨语言关键）
//!
//! 键顺序：`nlohmann::json` 的对象是 `std::map`、Go 的 `encoding/json` 对 map
//! 按键排序、serde_json 默认的 `Map` 也是 `BTreeMap` —— **三方都是字典序**，
//! 所以同一张表编出来的字节顺序一致，可以做字节级对拍。
//!
//! 字符串转义：serde_json 与 nlohmann 都只做 RFC 8259 必需转义（不转 `<>&`），
//! 而 Go 的 `encoding/json` 默认会把 `<`/`>`/`&` 转成 `\u003c`。这是既有的跨语言
//! 差异（语义等价，字节不同），因此对拍脚本应比较**解析后的值**，而不是原始字节。

use serde_json::{Map, Value};
use tyke_common::MAX_METADATA_LEN;

use crate::error::ProtocolError;

/// 9 个保留键：请求 7 键与响应 9 键的并集（PROTOCOL.md §6.1）。
///
/// 自定义 headers 里的这些键既不能覆盖已知字段，也不能进入 headers。
pub const RESERVED_METADATA_KEYS: &[&str] = &[
    "module",
    "route",
    "msg_uuid",
    "async_uuid",
    "content_type",
    "timestamp",
    "timeout",
    "status",
    "reason",
];

const REQUEST_STRING_KEYS: &[&str] = &[
    "module",
    "route",
    "msg_uuid",
    "async_uuid",
    "content_type",
    "timestamp",
];

const RESPONSE_STRING_KEYS: &[&str] = &[
    "module",
    "route",
    "msg_uuid",
    "async_uuid",
    "content_type",
    "timestamp",
    "reason",
];

/// JSON 数字 token 是否是不含 `.`/`e`/`E` 的整数（Go 侧 `strictJSONIntegerToken` 同规则）。
fn is_integer_token(raw: &str) -> bool {
    !raw.is_empty() && !raw.bytes().any(|b| matches!(b, b'.' | b'e' | b'E'))
}

/// 校验解码得到的数值在协议支持域内（PROTOCOL.md §6.1）：
/// 整数 token 必须落在 `-2^63 .. 2^64-1`，浮点 token 必须可表示为有限 binary64。
fn validate_decoded_number(n: &serde_json::Number) -> Result<(), ProtocolError> {
    let raw = n.as_str();
    if is_integer_token(raw) {
        if raw.starts_with('-') {
            if raw.parse::<i64>().is_err() {
                return Err(ProtocolError::MetadataValueOutOfDomain {
                    detail: format!("integer {raw} is out of range for int64"),
                });
            }
        } else if raw.parse::<i64>().is_err() && raw.parse::<u64>().is_err() {
            return Err(ProtocolError::MetadataValueOutOfDomain {
                detail: format!("integer {raw} is out of range for uint64"),
            });
        }
    } else if n.as_f64().is_none() {
        return Err(ProtocolError::MetadataValueOutOfDomain {
            detail: format!("number {raw} is not a finite binary64"),
        });
    }
    Ok(())
}

fn validate_encoded_number(n: &serde_json::Number) -> Result<(), ProtocolError> {
    validate_decoded_number(n).map_err(|e| match e {
        ProtocolError::MetadataValueOutOfDomain { detail } => {
            ProtocolError::MetadataEncodeFailed { detail }
        }
        other => other,
    })
}

fn walk_numbers(value: &Value, encode: bool) -> Result<(), ProtocolError> {
    match value {
        Value::Number(n) => {
            if encode {
                validate_encoded_number(n)
            } else {
                validate_decoded_number(n)
            }
        }
        Value::Array(items) => {
            for item in items {
                walk_numbers(item, encode)?;
            }
            Ok(())
        }
        Value::Object(map) => {
            for v in map.values() {
                walk_numbers(v, encode)?;
            }
            Ok(())
        }
        Value::Null | Value::Bool(_) | Value::String(_) => Ok(()),
    }
}

/// 已知字段必须是 JSON 字符串；缺失取 `""`，`null`/类型不符判非法。
fn check_string_field(map: &Map<String, Value>, key: &str) -> Result<(), ProtocolError> {
    match map.get(key) {
        None | Some(Value::String(_)) => Ok(()),
        Some(_) => Err(ProtocolError::MetadataValueOutOfDomain {
            detail: format!("known field \"{key}\" must be a JSON string"),
        }),
    }
}

/// 已知非负整数（`timeout`）：token 必须是整数且非负，缺失取 0。
fn check_uint64_field(map: &Map<String, Value>, key: &str) -> Result<(), ProtocolError> {
    match map.get(key) {
        None => Ok(()),
        Some(Value::Number(n)) => {
            let raw = n.as_str();
            if !is_integer_token(raw) {
                return Err(ProtocolError::MetadataValueOutOfDomain {
                    detail: format!("known field \"{key}\" must be a JSON integer, got {raw}"),
                });
            }
            if raw.starts_with('-') {
                // JSON 整数字面量 "-0" 的数值为 0，属于非负整数；其余负号 token 拒绝。
                if raw == "-0" {
                    return Ok(());
                }
                return Err(ProtocolError::MetadataValueOutOfDomain {
                    detail: format!("known field \"{key}\" must be a non-negative integer"),
                });
            }
            if raw.parse::<u64>().is_err() {
                return Err(ProtocolError::MetadataValueOutOfDomain {
                    detail: format!("known field \"{key}\" out of range for uint64: {raw}"),
                });
            }
            Ok(())
        }
        Some(other) => Err(ProtocolError::MetadataValueOutOfDomain {
            detail: format!("known field \"{key}\" must be a JSON integer, got {other}"),
        }),
    }
}

/// 已知整数（`status`）必须在 `[0, 2^32-1]`，缺失取 0。
fn check_status_field(map: &Map<String, Value>) -> Result<(), ProtocolError> {
    match map.get("status") {
        None => Ok(()),
        Some(Value::Number(n)) => {
            let raw = n.as_str();
            if !is_integer_token(raw) {
                return Err(ProtocolError::MetadataValueOutOfDomain {
                    detail: format!("known field \"status\" must be a JSON integer, got {raw}"),
                });
            }
            let out_of_range = || ProtocolError::MetadataValueOutOfDomain {
                detail: format!("known field \"status\" out of range [0, 4294967295]: {raw}"),
            };
            if raw.starts_with('-') {
                return if raw.parse::<i64>() == Ok(0) {
                    Ok(())
                } else {
                    Err(out_of_range())
                };
            }
            match raw.parse::<u64>() {
                Ok(v) if v <= u32::MAX as u64 => Ok(()),
                _ => Err(out_of_range()),
            }
        }
        Some(other) => Err(ProtocolError::MetadataValueOutOfDomain {
            detail: format!("known field \"status\" must be a JSON integer, got {other}"),
        }),
    }
}

/// 元数据：一个有序（字典序）的 JSON 对象。
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Metadata(Map<String, Value>);

impl Metadata {
    /// 空元数据。
    pub fn new() -> Self {
        Self(Map::new())
    }

    /// 从现有 map 构造。
    pub fn from_map(map: Map<String, Value>) -> Self {
        Self(map)
    }

    /// 写入字符串值。
    pub fn insert_str(&mut self, key: &str, value: impl Into<String>) -> &mut Self {
        self.0.insert(key.to_owned(), Value::String(value.into()));
        self
    }

    /// 写入无符号整数值（`timeout` / `status` 等用小整数）。
    pub fn insert_u64(&mut self, key: &str, value: u64) -> &mut Self {
        self.0.insert(key.to_owned(), Value::from(value));
        self
    }

    /// 写入有符号整数值。
    pub fn insert_i64(&mut self, key: &str, value: i64) -> &mut Self {
        self.0.insert(key.to_owned(), Value::from(value));
        self
    }

    /// 写入布尔值。
    pub fn insert_bool(&mut self, key: &str, value: bool) -> &mut Self {
        self.0.insert(key.to_owned(), Value::Bool(value));
        self
    }

    /// 写入 `null`。
    ///
    /// 与"不写这个键"语义不同：`null` 表示"显式置空"，缺少表示"未设置"，
    /// 与 Go 侧 `NewJsonNilValue` 的区分一致。
    pub fn insert_null(&mut self, key: &str) -> &mut Self {
        self.0.insert(key.to_owned(), Value::Null);
        self
    }

    /// 写入任意 JSON 值（嵌套对象/数组也允许）。
    pub fn insert_value(&mut self, key: &str, value: Value) -> &mut Self {
        self.0.insert(key.to_owned(), value);
        self
    }

    /// 取值。
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.0.get(key)
    }

    /// 取字符串；类型不符返回 `None`（不做隐式转换，避免"数字被当字符串"）。
    pub fn get_str(&self, key: &str) -> Option<&str> {
        self.0.get(key)?.as_str()
    }

    /// 取 u64。
    pub fn get_u64(&self, key: &str) -> Option<u64> {
        self.0.get(key)?.as_u64()
    }

    /// 取 i64。
    pub fn get_i64(&self, key: &str) -> Option<i64> {
        self.0.get(key)?.as_i64()
    }

    /// 取布尔。
    pub fn get_bool(&self, key: &str) -> Option<bool> {
        self.0.get(key)?.as_bool()
    }

    /// 删除一个键，返回是否存在。
    pub fn remove(&mut self, key: &str) -> bool {
        self.0.remove(key).is_some()
    }

    /// 键值对数量。
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// 是否为空。
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// 遍历（字典序）。
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Value)> {
        self.0.iter()
    }

    /// 按已知字段规则校验（请求方向：7 个字符串字段 + `timeout`；请求中的
    /// `status`/`reason` 不校验、不保留）。
    pub fn validate_request_fields(&self) -> Result<(), ProtocolError> {
        for key in REQUEST_STRING_KEYS {
            check_string_field(&self.0, key)?;
        }
        check_uint64_field(&self.0, "timeout")?;
        Ok(())
    }

    /// 按已知字段规则校验（响应方向：7 个字符串字段 + `reason` + `timeout` + `status`）。
    pub fn validate_response_fields(&self) -> Result<(), ProtocolError> {
        for key in RESPONSE_STRING_KEYS {
            check_string_field(&self.0, key)?;
        }
        check_uint64_field(&self.0, "timeout")?;
        check_status_field(&self.0)?;
        Ok(())
    }

    /// 全部值都必须在协议支持域内（整数/浮点范围）。
    pub fn validate_domain(&self) -> Result<(), ProtocolError> {
        for v in self.0.values() {
            walk_numbers(v, false)?;
        }
        Ok(())
    }

    /// 序列化为 JSON 字节，并校验支持域与 256 KiB 上限。
    ///
    /// 支持域之外的值（整数超出 `int64`/`uint64`、浮点溢出为非有限值）返回
    /// `MetadataEncodeFailed`（映射到 `EncodeFailed`(18)），不产生帧。
    pub fn encode(&self) -> Result<Vec<u8>, ProtocolError> {
        for v in self.0.values() {
            walk_numbers(v, true)?;
        }
        let bytes = serde_json::to_vec(&Value::Object(self.0.clone())).map_err(|e| {
            ProtocolError::MetadataInvalidJson {
                detail: e.to_string(),
            }
        })?;
        if bytes.len() > MAX_METADATA_LEN {
            return Err(ProtocolError::MetadataTooLarge {
                len: bytes.len(),
                max: MAX_METADATA_LEN,
            });
        }
        Ok(bytes)
    }

    /// 从 JSON 字节解析；必须是对象（数组/标量一律拒绝）。
    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        if bytes.is_empty() {
            // 空元数据段是合法的：等价于 `{}`（对齐 C++/Go 的"缺省即为空"）。
            return Ok(Self::new());
        }
        if bytes.len() > MAX_METADATA_LEN {
            return Err(ProtocolError::MetadataTooLarge {
                len: bytes.len(),
                max: MAX_METADATA_LEN,
            });
        }
        let value: Value =
            serde_json::from_slice(bytes).map_err(|e| ProtocolError::MetadataInvalidJson {
                detail: e.to_string(),
            })?;
        match value {
            Value::Object(map) => {
                for v in map.values() {
                    walk_numbers(v, false)?;
                }
                Ok(Self(map))
            }
            _ => Err(ProtocolError::MetadataNotObject),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn keys_are_sorted_so_bytes_are_deterministic() {
        let mut m = Metadata::new();
        m.insert_str("module", "demo")
            .insert_str("async_uuid", "a-1")
            .insert_u64("timeout", 5000);
        let bytes = m.encode().unwrap();
        // 字典序：async_uuid < module < timeout
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            r#"{"async_uuid":"a-1","module":"demo","timeout":5000}"#
        );
    }

    #[test]
    fn roundtrip_preserves_unknown_keys_and_types() {
        let raw = br#"{"module":"m","x-custom":{"a":1,"b":true},"timeout":5000,"nil":null}"#;
        let m = Metadata::decode(raw).unwrap();
        assert_eq!(m.get_str("module"), Some("m"));
        assert_eq!(m.get_u64("timeout"), Some(5000));
        assert!(m.get("nil").unwrap().is_null());
        assert_eq!(m.get("x-custom").unwrap(), &json!({"a":1,"b":true}));
        // 再编回去，键仍按字典序
        assert_eq!(
            String::from_utf8(m.encode().unwrap()).unwrap(),
            r#"{"module":"m","nil":null,"timeout":5000,"x-custom":{"a":1,"b":true}}"#
        );
    }

    #[test]
    fn empty_bytes_decode_to_empty_map() {
        assert!(Metadata::decode(b"").unwrap().is_empty());
    }

    #[test]
    fn non_object_json_is_rejected() {
        assert_eq!(
            Metadata::decode(b"[1,2]").unwrap_err(),
            ProtocolError::MetadataNotObject
        );
        assert_eq!(
            Metadata::decode(b"42").unwrap_err(),
            ProtocolError::MetadataNotObject
        );
        assert!(matches!(
            Metadata::decode(b"{\"a\":}").unwrap_err(),
            ProtocolError::MetadataInvalidJson { .. }
        ));
    }

    #[test]
    fn oversized_metadata_is_rejected_on_encode() {
        let mut m = Metadata::new();
        m.insert_str("k", "x".repeat(MAX_METADATA_LEN));
        assert!(matches!(
            m.encode().unwrap_err(),
            ProtocolError::MetadataTooLarge { .. }
        ));
    }

    #[test]
    fn decode_rejects_out_of_domain_numbers_and_lone_surrogates() {
        assert!(matches!(
            Metadata::decode(br#"{"n":18446744073709551616}"#).unwrap_err(),
            ProtocolError::MetadataValueOutOfDomain { .. }
        ));
        assert!(matches!(
            Metadata::decode(br#"{"n":-9223372036854775809}"#).unwrap_err(),
            ProtocolError::MetadataValueOutOfDomain { .. }
        ));
        assert!(matches!(
            Metadata::decode(br#"{"n":1e400}"#).unwrap_err(),
            ProtocolError::MetadataValueOutOfDomain { .. }
        ));
        assert!(matches!(
            Metadata::decode(br#"{"n":-1e400}"#).unwrap_err(),
            ProtocolError::MetadataValueOutOfDomain { .. }
        ));
        assert!(matches!(
            Metadata::decode(br#"{"x":"\ud800"}"#).unwrap_err(),
            ProtocolError::MetadataInvalidJson { .. }
        ));
        // 规范内极值可解码且保持精确
        let m = Metadata::decode(
            br#"{"max":18446744073709551615,"min":-9223372036854775808,"big":9007199254740993}"#,
        )
        .unwrap();
        assert_eq!(
            String::from_utf8(m.encode().unwrap()).unwrap(),
            r#"{"big":9007199254740993,"max":18446744073709551615,"min":-9223372036854775808}"#
        );
        // 有限浮点可解码
        assert!(Metadata::decode(br#"{"f":1e308,"g":-0.0,"h":1e2}"#).is_ok());
    }

    #[test]
    fn encode_rejects_out_of_domain_numbers_with_encode_failed() {
        let mut m = Metadata::new();
        m.insert_value("n", serde_json::from_str("18446744073709551616").unwrap());
        assert!(matches!(
            m.encode().unwrap_err(),
            ProtocolError::MetadataEncodeFailed { .. }
        ));
        let mut m = Metadata::new();
        m.insert_value("n", serde_json::from_str("1e400").unwrap());
        assert!(matches!(
            m.encode().unwrap_err(),
            ProtocolError::MetadataEncodeFailed { .. }
        ));
        // 非有限 f64 经 Value::from 变成 null（serde_json 语义），不会产生非法数字
        let mut m = Metadata::new();
        m.insert_value("nil", Value::from(f64::NAN));
        assert_eq!(
            String::from_utf8(m.encode().unwrap()).unwrap(),
            r#"{"nil":null}"#
        );
    }

    #[test]
    fn known_field_validation_distinguishes_directions() {
        // 请求方向：module 必须字符串；status/reason 不校验
        assert!(
            Metadata::decode(br#"{"module":123}"#)
                .unwrap()
                .validate_request_fields()
                .is_err()
        );
        assert!(
            Metadata::decode(br#"{"module":null}"#)
                .unwrap()
                .validate_request_fields()
                .is_err()
        );
        assert!(
            Metadata::decode(br#"{"timeout":-1}"#)
                .unwrap()
                .validate_request_fields()
                .is_err()
        );
        assert!(
            Metadata::decode(br#"{"timeout":1.0}"#)
                .unwrap()
                .validate_request_fields()
                .is_err()
        );
        assert!(Metadata::decode(br#"{"timeout":18446744073709551616}"#).is_err());
        assert!(
            Metadata::decode(br#"{"status":"x"}"#)
                .unwrap()
                .validate_request_fields()
                .is_ok()
        );
        assert!(
            Metadata::decode(br#"{"module":123,"timeout":5}"#)
                .unwrap()
                .validate_response_fields()
                .is_err()
        );
        // 响应方向：reason 字符串、status 0..2^32-1
        assert!(
            Metadata::decode(br#"{"reason":1}"#)
                .unwrap()
                .validate_response_fields()
                .is_err()
        );
        assert!(
            Metadata::decode(br#"{"status":4294967296}"#)
                .unwrap()
                .validate_response_fields()
                .is_err()
        );
        assert!(
            Metadata::decode(br#"{"status":-1}"#)
                .unwrap()
                .validate_response_fields()
                .is_err()
        );
        assert!(
            Metadata::decode(br#"{"status":4294967295}"#)
                .unwrap()
                .validate_response_fields()
                .is_ok()
        );
        // 缺失取默认，合法
        assert!(Metadata::new().validate_request_fields().is_ok());
        assert!(
            Metadata::decode(br#"{"status":0,"timeout":0,"reason":""}"#)
                .unwrap()
                .validate_response_fields()
                .is_ok()
        );
        // JSON 整数字面量 -0 的数值为 0（§6.1/§6.3）：timeout/status 均按 0 接受
        assert!(
            Metadata::decode(br#"{"timeout":-0}"#)
                .unwrap()
                .validate_request_fields()
                .is_ok()
        );
        assert!(
            Metadata::decode(br#"{"status":-0}"#)
                .unwrap()
                .validate_response_fields()
                .is_ok()
        );
    }

    #[test]
    fn string_escaping_matches_rfc_and_keeps_angle_brackets() {
        let mut m = Metadata::new();
        m.insert_str("route", "<x>&y\"z\\w\n");
        let out = String::from_utf8(m.encode().unwrap()).unwrap();
        // 与 nlohmann/serde_json 一致：不把 <>& 转义成 \u00xx
        assert!(out.contains("<x>&y"), "实际输出：{out}");
        assert!(out.contains("\\\"z"), "双引号必须转义：{out}");
    }
}
