//! Valve KeyValues: text (VDF) and binary parsers, with case-insensitive lookup like
//! SteamKit2's `KeyValue` indexer.

use std::fmt;

use crate::error::{Error, Result};

#[derive(Clone, Default)]
pub struct KeyValue {
    pub name: String,
    pub value: Option<String>,
    pub children: Vec<KeyValue>,
}

static INVALID: KeyValue = KeyValue {
    name: String::new(),
    value: None,
    children: Vec::new(),
};

impl KeyValue {
    pub fn new(name: impl Into<String>) -> Self {
        KeyValue {
            name: name.into(),
            value: None,
            children: Vec::new(),
        }
    }

    /// Case-insensitive child lookup. Returns an empty "invalid" node when missing,
    /// so lookups can be chained (`kv.get("depots").get("123")`).
    pub fn get(&self, key: &str) -> &KeyValue {
        self.find(key).unwrap_or(&INVALID)
    }

    pub fn find(&self, key: &str) -> Option<&KeyValue> {
        self.children
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(key))
    }

    pub fn is_valid(&self) -> bool {
        !std::ptr::eq(self, &INVALID)
    }

    pub fn as_str(&self) -> Option<&str> {
        self.value.as_deref()
    }

    pub fn as_u32(&self) -> Option<u32> {
        self.value.as_deref().and_then(|v| v.trim().parse().ok())
    }

    pub fn as_u64(&self) -> Option<u64> {
        self.value.as_deref().and_then(|v| v.trim().parse().ok())
    }

    /// SteamKit semantics: "1"/"true" (and any non-zero integer) are true.
    pub fn as_bool(&self) -> bool {
        match self.value.as_deref().map(str::trim) {
            Some(v) if v.eq_ignore_ascii_case("true") => true,
            Some(v) => v.parse::<i64>().map(|n| n != 0).unwrap_or(false),
            None => false,
        }
    }

    /// Parse a text KeyValues document (may contain a trailing NUL).
    pub fn parse_text(input: &[u8]) -> Result<KeyValue> {
        let text = String::from_utf8_lossy(input);
        let text = text.trim_end_matches('\0');
        let mut p = TextParser {
            s: text.as_bytes(),
            pos: 0,
        };
        let name = p
            .token()?
            .ok_or_else(|| Error::Corrupt("empty KeyValues document".into()))?;
        let mut root = KeyValue::new(name.text);
        match p.token()? {
            Some(Token {
                text,
                quoted: false,
            }) if text == "{" => p.parse_children(&mut root)?,
            Some(t) => root.value = Some(t.text),
            None => {}
        }
        Ok(root)
    }

    /// Parse binary KeyValues (as used by PICS package info, after its 4 byte format header).
    pub fn parse_binary(input: &[u8]) -> Result<KeyValue> {
        let mut r = BinReader { b: input, pos: 0 };
        let mut root = KeyValue::new("");
        r.read_children(&mut root, 0)?;
        // The document is a single root node.
        if root.children.len() == 1 {
            Ok(root.children.pop().unwrap())
        } else {
            Ok(root)
        }
    }
}

impl fmt::Debug for KeyValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.children.is_empty() {
            write!(f, "{:?}={:?}", self.name, self.value)
        } else {
            f.debug_map().entry(&self.name, &self.children).finish()
        }
    }
}

struct Token {
    text: String,
    quoted: bool,
}

struct TextParser<'a> {
    s: &'a [u8],
    pos: usize,
}

impl TextParser<'_> {
    fn skip_ws_and_comments(&mut self) {
        loop {
            while self.pos < self.s.len() && self.s[self.pos].is_ascii_whitespace() {
                self.pos += 1;
            }
            if self.s[self.pos..].starts_with(b"//") {
                while self.pos < self.s.len() && self.s[self.pos] != b'\n' {
                    self.pos += 1;
                }
                continue;
            }
            break;
        }
    }

    fn token(&mut self) -> Result<Option<Token>> {
        loop {
            self.skip_ws_and_comments();
            if self.pos >= self.s.len() {
                return Ok(None);
            }
            let c = self.s[self.pos];
            match c {
                b'{' | b'}' => {
                    self.pos += 1;
                    return Ok(Some(Token {
                        text: (c as char).to_string(),
                        quoted: false,
                    }));
                }
                b'[' => {
                    // Conditional such as [$WIN32]; ignored like SteamKit does.
                    while self.pos < self.s.len() && self.s[self.pos] != b']' {
                        self.pos += 1;
                    }
                    self.pos += 1;
                    continue;
                }
                b'"' => {
                    self.pos += 1;
                    let mut out = Vec::new();
                    while self.pos < self.s.len() {
                        let c = self.s[self.pos];
                        self.pos += 1;
                        match c {
                            b'"' => {
                                return Ok(Some(Token {
                                    text: String::from_utf8_lossy(&out).into_owned(),
                                    quoted: true,
                                }));
                            }
                            b'\\' if self.pos < self.s.len() => {
                                let e = self.s[self.pos];
                                self.pos += 1;
                                match e {
                                    b'n' => out.push(b'\n'),
                                    b't' => out.push(b'\t'),
                                    b'\\' => out.push(b'\\'),
                                    b'"' => out.push(b'"'),
                                    other => {
                                        out.push(b'\\');
                                        out.push(other);
                                    }
                                }
                            }
                            _ => out.push(c),
                        }
                    }
                    return Err(Error::Corrupt("unterminated string in KeyValues".into()));
                }
                _ => {
                    let start = self.pos;
                    while self.pos < self.s.len() {
                        let c = self.s[self.pos];
                        if c.is_ascii_whitespace() || c == b'"' || c == b'{' || c == b'}' {
                            break;
                        }
                        self.pos += 1;
                    }
                    return Ok(Some(Token {
                        text: String::from_utf8_lossy(&self.s[start..self.pos]).into_owned(),
                        quoted: false,
                    }));
                }
            }
        }
    }

    fn parse_children(&mut self, parent: &mut KeyValue) -> Result<()> {
        loop {
            let Some(key) = self.token()? else {
                // Tolerate a missing closing brace at end of input.
                return Ok(());
            };
            if !key.quoted && key.text == "}" {
                return Ok(());
            }
            let mut node = KeyValue::new(key.text);
            match self.token()? {
                Some(Token {
                    text,
                    quoted: false,
                }) if text == "{" => {
                    self.parse_children(&mut node)?;
                }
                Some(Token {
                    text,
                    quoted: false,
                }) if text == "}" => {
                    parent.children.push(node);
                    return Ok(());
                }
                Some(t) => node.value = Some(t.text),
                None => {
                    parent.children.push(node);
                    return Ok(());
                }
            }
            parent.children.push(node);
        }
    }
}

struct BinReader<'a> {
    b: &'a [u8],
    pos: usize,
}

impl BinReader<'_> {
    fn byte(&mut self) -> Result<u8> {
        let v = *self
            .b
            .get(self.pos)
            .ok_or_else(|| Error::Corrupt("truncated binary KeyValues".into()))?;
        self.pos += 1;
        Ok(v)
    }

    fn bytes(&mut self, n: usize) -> Result<&[u8]> {
        if self.pos + n > self.b.len() {
            return Err(Error::Corrupt("truncated binary KeyValues".into()));
        }
        let s = &self.b[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    fn cstr(&mut self) -> Result<String> {
        let start = self.pos;
        while self.pos < self.b.len() && self.b[self.pos] != 0 {
            self.pos += 1;
        }
        if self.pos >= self.b.len() {
            return Err(Error::Corrupt(
                "unterminated string in binary KeyValues".into(),
            ));
        }
        let s = String::from_utf8_lossy(&self.b[start..self.pos]).into_owned();
        self.pos += 1;
        Ok(s)
    }

    fn read_children(&mut self, parent: &mut KeyValue, depth: usize) -> Result<()> {
        if depth > 64 {
            return Err(Error::Corrupt("binary KeyValues nested too deeply".into()));
        }
        loop {
            if self.pos >= self.b.len() {
                return Ok(());
            }
            let ty = self.byte()?;
            if ty == 8 || ty == 11 {
                return Ok(());
            }
            let name = self.cstr()?;
            let mut node = KeyValue::new(name);
            match ty {
                0 => self.read_children(&mut node, depth + 1)?,
                1 => node.value = Some(self.cstr()?),
                2 => {
                    node.value =
                        Some(i32::from_le_bytes(self.bytes(4)?.try_into().unwrap()).to_string())
                }
                3 => {
                    node.value =
                        Some(f32::from_le_bytes(self.bytes(4)?.try_into().unwrap()).to_string())
                }
                4 | 6 => {
                    node.value =
                        Some(u32::from_le_bytes(self.bytes(4)?.try_into().unwrap()).to_string())
                }
                5 => {
                    // Wide string: UTF-16LE NUL terminated.
                    let mut units = Vec::new();
                    loop {
                        let u = u16::from_le_bytes(self.bytes(2)?.try_into().unwrap());
                        if u == 0 {
                            break;
                        }
                        units.push(u);
                    }
                    node.value = Some(String::from_utf16_lossy(&units));
                }
                7 => {
                    node.value =
                        Some(u64::from_le_bytes(self.bytes(8)?.try_into().unwrap()).to_string())
                }
                10 => {
                    node.value =
                        Some(i64::from_le_bytes(self.bytes(8)?.try_into().unwrap()).to_string())
                }
                other => {
                    return Err(Error::Corrupt(format!(
                        "unknown binary KeyValues type {other}"
                    )));
                }
            }
            parent.children.push(node);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_basic() {
        let doc = br#"
"appinfo"
{
    "appid"  "730"
    // comment
    "common" { "name" "Counter-Strike 2" "FreeToDownload" "1" }
    "depots"
    {
        "731" { "manifests" { "public" { "gid" "123" "size" "5" } } "config" { "oslist" "windows,linux" } }
        "branches" { "public" { "buildid" "99" } }
        unquoted value
        "esc" "a\"b\\c"
    }
}
"#;
        let kv = KeyValue::parse_text(doc).unwrap();
        assert_eq!(kv.name, "appinfo");
        assert_eq!(
            kv.get("COMMON").get("name").as_str(),
            Some("Counter-Strike 2")
        );
        assert!(kv.get("common").get("freetodownload").as_bool());
        let depots = kv.get("depots");
        assert_eq!(
            depots
                .get("731")
                .get("manifests")
                .get("public")
                .get("gid")
                .as_u64(),
            Some(123)
        );
        assert_eq!(
            depots.get("branches").get("public").get("buildid").as_u32(),
            Some(99)
        );
        assert_eq!(depots.get("unquoted").as_str(), Some("value"));
        assert_eq!(depots.get("esc").as_str(), Some("a\"b\\c"));
        assert!(!depots.get("missing").is_valid());
        assert!(depots.get("missing").get("deeper").as_str().is_none());
    }

    #[test]
    fn binary_basic() {
        let mut b = vec![0u8];
        b.extend_from_slice(b"17906\0");
        b.push(0);
        b.extend_from_slice(b"appids\0");
        b.push(2);
        b.extend_from_slice(b"0\0");
        b.extend_from_slice(&740i32.to_le_bytes());
        b.push(8);
        b.push(1);
        b.extend_from_slice(b"name\0anon\0");
        b.push(8);
        b.push(8);
        let kv = KeyValue::parse_binary(&b).unwrap();
        assert_eq!(kv.name, "17906");
        assert_eq!(kv.get("appids").children[0].as_u32(), Some(740));
        assert_eq!(kv.get("name").as_str(), Some("anon"));
    }
}
