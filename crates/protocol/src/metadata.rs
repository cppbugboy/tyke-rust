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

    /// 序列化为 JSON 字节，并校验 256 KiB 上限。
    pub fn encode(&self) -> Result<Vec<u8>, ProtocolError> {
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
            Value::Object(map) => Ok(Self(map)),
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
    fn string_escaping_matches_rfc_and_keeps_angle_brackets() {
        let mut m = Metadata::new();
        m.insert_str("route", "<x>&y\"z\\w\n");
        let out = String::from_utf8(m.encode().unwrap()).unwrap();
        // 与 nlohmann/serde_json 一致：不把 <>& 转义成 \u00xx
        assert!(out.contains("<x>&y"), "实际输出：{out}");
        assert!(out.contains("\\\"z"), "双引号必须转义：{out}");
    }
}
