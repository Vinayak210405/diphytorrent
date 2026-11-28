//! Bencode: the serialization format used by `.torrent` files, trackers and the DHT.
//!
//! Grammar:
//! - integer:     `i<decimal>e`        e.g. `i42e`, `i-7e`
//! - byte string: `<len>:<bytes>`      e.g. `4:spam`
//! - list:        `l<values>e`         e.g. `l4:spami42ee`
//! - dictionary:  `d<key><value>...e`  keys are byte strings, sorted by raw bytes
//!
//! The decoder is strict about things the spec forbids (leading zeros, `-0`,
//! trailing data) but lenient about dictionary key order, because real-world
//! torrents sometimes get that wrong. That leniency is exactly why info hashes
//! must be computed over the *original* bytes: use [`dict_value_span`] to find
//! them, never re-encode.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;

/// Maximum nesting depth of lists/dicts. Protects against stack overflow from
/// malicious input like `llllllll...`.
pub const MAX_DEPTH: usize = 256;

/// A decoded bencode value.
///
/// Byte strings stay as raw bytes: they are often not UTF-8 (e.g. `pieces`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<Value>),
    Dict(BTreeMap<Vec<u8>, Value>),
}

impl Value {
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Bytes(b) => Some(b),
            _ => None,
        }
    }

    /// The byte string as UTF-8, if it is valid UTF-8.
    pub fn as_str(&self) -> Option<&str> {
        self.as_bytes().and_then(|b| std::str::from_utf8(b).ok())
    }

    pub fn as_list(&self) -> Option<&[Value]> {
        match self {
            Value::List(l) => Some(l),
            _ => None,
        }
    }

    pub fn as_dict(&self) -> Option<&BTreeMap<Vec<u8>, Value>> {
        match self {
            Value::Dict(d) => Some(d),
            _ => None,
        }
    }

    /// Shorthand for looking up a key in a dict value.
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.as_dict().and_then(|d| d.get(key.as_bytes()))
    }
}

impl From<i64> for Value {
    fn from(i: i64) -> Self {
        Value::Int(i)
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Value::Bytes(s.as_bytes().to_vec())
    }
}

impl From<&[u8]> for Value {
    fn from(b: &[u8]) -> Self {
        Value::Bytes(b.to_vec())
    }
}

impl From<Vec<u8>> for Value {
    fn from(b: Vec<u8>) -> Self {
        Value::Bytes(b)
    }
}

/// What went wrong, and at which byte offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    pub kind: ErrorKind,
    pub pos: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorKind {
    UnexpectedEof,
    UnexpectedByte(u8),
    InvalidInteger,
    IntegerOverflow,
    InvalidLength,
    NonStringKey,
    DuplicateKey,
    TooDeep,
    TrailingData,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let what = match &self.kind {
            ErrorKind::UnexpectedEof => "unexpected end of input".to_string(),
            ErrorKind::UnexpectedByte(b) => format!("unexpected byte 0x{b:02x}"),
            ErrorKind::InvalidInteger => "invalid integer".to_string(),
            ErrorKind::IntegerOverflow => "integer overflow".to_string(),
            ErrorKind::InvalidLength => "invalid string length".to_string(),
            ErrorKind::NonStringKey => "dictionary key is not a byte string".to_string(),
            ErrorKind::DuplicateKey => "duplicate dictionary key".to_string(),
            ErrorKind::TooDeep => format!("nesting deeper than {MAX_DEPTH}"),
            ErrorKind::TrailingData => "trailing data after value".to_string(),
        };
        write!(f, "bencode: {what} at byte {}", self.pos)
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

/// Decode exactly one value. Trailing bytes are an error.
pub fn decode(input: &[u8]) -> Result<Value> {
    let mut p = Parser::new(input);
    let v = p.value(0)?;
    p.finish()?;
    Ok(v)
}

/// Decode one value from the start of `input`, returning it and the number of
/// bytes consumed. Useful for messages that carry data after a bencoded
/// header (e.g. BEP 9 metadata pieces).
pub fn decode_prefix(input: &[u8]) -> Result<(Value, usize)> {
    let mut p = Parser::new(input);
    let v = p.value(0)?;
    Ok((v, p.pos))
}

/// Find the exact byte range of `key`'s value in a top-level dictionary.
///
/// This is how the info hash is computed: `sha1(&data[dict_value_span(data, b"info")?])`.
/// Returns `Ok(None)` if the key is absent. The whole input is validated.
pub fn dict_value_span(input: &[u8], key: &[u8]) -> Result<Option<Range<usize>>> {
    let mut p = Parser::new(input);
    p.expect(b'd')?;
    let mut found = None;
    while p.peek()? != b'e' {
        if p.peek()? < b'0' || p.peek()? > b'9' {
            return Err(p.err(ErrorKind::NonStringKey));
        }
        let k = p.bytes()?;
        let start = p.pos;
        p.value(1)?;
        if k == key && found.is_none() {
            found = Some(start..p.pos);
        }
    }
    p.pos += 1; // 'e'
    p.finish()?;
    Ok(found)
}

/// Encode a value in canonical form (dict keys sorted by raw bytes).
pub fn encode(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    encode_into(value, &mut out);
    out
}

pub fn encode_into(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Int(i) => {
            out.push(b'i');
            out.extend_from_slice(i.to_string().as_bytes());
            out.push(b'e');
        }
        Value::Bytes(b) => {
            out.extend_from_slice(b.len().to_string().as_bytes());
            out.push(b':');
            out.extend_from_slice(b);
        }
        Value::List(items) => {
            out.push(b'l');
            for item in items {
                encode_into(item, out);
            }
            out.push(b'e');
        }
        Value::Dict(map) => {
            // BTreeMap<Vec<u8>, _> iterates in lexicographic byte order,
            // which is exactly what bencode requires.
            out.push(b'd');
            for (k, v) in map {
                encode_into(&Value::Bytes(k.clone()), out);
                encode_into(v, out);
            }
            out.push(b'e');
        }
    }
}

struct Parser<'a> {
    input: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn new(input: &'a [u8]) -> Self {
        Parser { input, pos: 0 }
    }

    fn err(&self, kind: ErrorKind) -> Error {
        Error {
            kind,
            pos: self.pos,
        }
    }

    fn peek(&self) -> Result<u8> {
        self.input
            .get(self.pos)
            .copied()
            .ok_or_else(|| self.err(ErrorKind::UnexpectedEof))
    }

    fn expect(&mut self, b: u8) -> Result<()> {
        let got = self.peek()?;
        if got != b {
            return Err(self.err(ErrorKind::UnexpectedByte(got)));
        }
        self.pos += 1;
        Ok(())
    }

    fn finish(&self) -> Result<()> {
        if self.pos != self.input.len() {
            return Err(self.err(ErrorKind::TrailingData));
        }
        Ok(())
    }

    fn value(&mut self, depth: usize) -> Result<Value> {
        match self.peek()? {
            b'i' => self.int().map(Value::Int),
            b'0'..=b'9' => self.bytes().map(|b| Value::Bytes(b.to_vec())),
            b'l' => {
                if depth >= MAX_DEPTH {
                    return Err(self.err(ErrorKind::TooDeep));
                }
                self.pos += 1;
                let mut items = Vec::new();
                while self.peek()? != b'e' {
                    items.push(self.value(depth + 1)?);
                }
                self.pos += 1;
                Ok(Value::List(items))
            }
            b'd' => {
                if depth >= MAX_DEPTH {
                    return Err(self.err(ErrorKind::TooDeep));
                }
                self.pos += 1;
                let mut map = BTreeMap::new();
                while self.peek()? != b'e' {
                    if !self.peek()?.is_ascii_digit() {
                        return Err(self.err(ErrorKind::NonStringKey));
                    }
                    let key_pos = self.pos;
                    let k = self.bytes()?.to_vec();
                    let v = self.value(depth + 1)?;
                    if map.insert(k, v).is_some() {
                        return Err(Error {
                            kind: ErrorKind::DuplicateKey,
                            pos: key_pos,
                        });
                    }
                }
                self.pos += 1;
                Ok(Value::Dict(map))
            }
            other => Err(self.err(ErrorKind::UnexpectedByte(other))),
        }
    }

    /// `i<digits>e`, rejecting `i-0e`, `i03e`, `ie`, `i-e`.
    fn int(&mut self) -> Result<i64> {
        let start = self.pos;
        self.expect(b'i')?;
        let digits_start = self.pos;
        let end = self.input[digits_start..]
            .iter()
            .position(|&b| b == b'e')
            .map(|i| digits_start + i)
            .ok_or(Error {
                kind: ErrorKind::UnexpectedEof,
                pos: self.input.len(),
            })?;
        let s = &self.input[digits_start..end];
        let invalid = Error {
            kind: ErrorKind::InvalidInteger,
            pos: start,
        };
        let (neg, mag) = match s.split_first() {
            Some((b'-', rest)) => (true, rest),
            _ => (false, s),
        };
        if mag.is_empty() || !mag.iter().all(u8::is_ascii_digit) {
            return Err(invalid);
        }
        if mag.len() > 1 && mag[0] == b'0' {
            return Err(invalid); // leading zero
        }
        if neg && mag == b"0" {
            return Err(invalid); // negative zero
        }
        // Safe: all bytes are ASCII digits / '-'.
        let text = std::str::from_utf8(s).map_err(|_| invalid.clone())?;
        let n = text.parse::<i64>().map_err(|_| Error {
            kind: ErrorKind::IntegerOverflow,
            pos: start,
        })?;
        self.pos = end + 1;
        Ok(n)
    }

    /// `<len>:<bytes>`, returning a slice of the input.
    fn bytes(&mut self) -> Result<&'a [u8]> {
        let start = self.pos;
        let invalid = Error {
            kind: ErrorKind::InvalidLength,
            pos: start,
        };
        // Scan only the leading digits, so `4spam` is reported as a bad
        // length instead of searching the whole input for a ':'.
        let colon = start
            + self.input[start..]
                .iter()
                .take_while(|b| b.is_ascii_digit())
                .count();
        match self.input.get(colon) {
            None => {
                return Err(Error {
                    kind: ErrorKind::UnexpectedEof,
                    pos: self.input.len(),
                });
            }
            Some(b':') => {}
            Some(_) => return Err(invalid),
        }
        let len_digits = &self.input[start..colon];
        if len_digits.is_empty() || (len_digits.len() > 1 && len_digits[0] == b'0') {
            return Err(invalid);
        }
        let len: usize = std::str::from_utf8(len_digits)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or(invalid)?;
        let data_start = colon + 1;
        let data_end = data_start.checked_add(len).ok_or(Error {
            kind: ErrorKind::InvalidLength,
            pos: start,
        })?;
        if data_end > self.input.len() {
            return Err(Error {
                kind: ErrorKind::UnexpectedEof,
                pos: self.input.len(),
            });
        }
        self.pos = data_end;
        Ok(&self.input[data_start..data_end])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kind(input: &[u8]) -> ErrorKind {
        decode(input).unwrap_err().kind
    }

    #[test]
    fn integers() {
        assert_eq!(decode(b"i0e").unwrap(), Value::Int(0));
        assert_eq!(decode(b"i42e").unwrap(), Value::Int(42));
        assert_eq!(decode(b"i-7e").unwrap(), Value::Int(-7));
        assert_eq!(
            decode(b"i9223372036854775807e").unwrap(),
            Value::Int(i64::MAX)
        );
        assert_eq!(
            decode(b"i-9223372036854775808e").unwrap(),
            Value::Int(i64::MIN)
        );
    }

    #[test]
    fn invalid_integers() {
        assert_eq!(kind(b"ie"), ErrorKind::InvalidInteger);
        assert_eq!(kind(b"i-e"), ErrorKind::InvalidInteger);
        assert_eq!(kind(b"i-0e"), ErrorKind::InvalidInteger);
        assert_eq!(kind(b"i03e"), ErrorKind::InvalidInteger);
        assert_eq!(kind(b"i1.5e"), ErrorKind::InvalidInteger);
        assert_eq!(kind(b"i+5e"), ErrorKind::InvalidInteger);
        assert_eq!(kind(b"i42"), ErrorKind::UnexpectedEof);
        assert_eq!(kind(b"i9223372036854775808e"), ErrorKind::IntegerOverflow);
    }

    #[test]
    fn byte_strings() {
        assert_eq!(decode(b"4:spam").unwrap(), Value::from("spam"));
        assert_eq!(decode(b"0:").unwrap(), Value::Bytes(vec![]));
        // Binary data, not UTF-8.
        assert_eq!(
            decode(b"3:\xff\x00\xfe").unwrap(),
            Value::Bytes(vec![0xff, 0, 0xfe])
        );
    }

    #[test]
    fn invalid_byte_strings() {
        assert_eq!(kind(b"5:spam"), ErrorKind::UnexpectedEof);
        assert_eq!(kind(b"04:spam"), ErrorKind::InvalidLength);
        assert_eq!(kind(b"4spam"), ErrorKind::InvalidLength);
        assert_eq!(kind(b"99999999999999999999999:x"), ErrorKind::InvalidLength);
    }

    #[test]
    fn lists_and_dicts() {
        let v = decode(b"d3:cow3:moo4:spaml1:a1:bi3eee").unwrap();
        assert_eq!(v.get("cow").unwrap().as_str(), Some("moo"));
        let list = v.get("spam").unwrap().as_list().unwrap();
        assert_eq!(list.len(), 3);
        assert_eq!(list[2].as_int(), Some(3));
        assert_eq!(decode(b"le").unwrap(), Value::List(vec![]));
        assert_eq!(decode(b"de").unwrap(), Value::Dict(BTreeMap::new()));
    }

    #[test]
    fn invalid_containers() {
        assert_eq!(kind(b"l4:spam"), ErrorKind::UnexpectedEof);
        assert_eq!(kind(b"di1e3:fooe"), ErrorKind::NonStringKey);
        assert_eq!(kind(b"d1:ai1e1:ai2ee"), ErrorKind::DuplicateKey);
        assert_eq!(kind(b"i1ei2e"), ErrorKind::TrailingData);
        assert_eq!(kind(b"x"), ErrorKind::UnexpectedByte(b'x'));
        assert_eq!(kind(b""), ErrorKind::UnexpectedEof);
    }

    #[test]
    fn unsorted_keys_are_accepted() {
        let v = decode(b"d1:bi2e1:ai1ee").unwrap();
        assert_eq!(v.get("a").unwrap().as_int(), Some(1));
        // Re-encoding sorts them, which is why info hashes use raw spans.
        assert_eq!(encode(&v), b"d1:ai1e1:bi2ee");
    }

    #[test]
    fn depth_limit() {
        let mut deep = vec![b'l'; MAX_DEPTH + 1];
        deep.extend(vec![b'e'; MAX_DEPTH + 1]);
        assert_eq!(kind(&deep), ErrorKind::TooDeep);

        let mut ok = vec![b'l'; MAX_DEPTH];
        ok.extend(vec![b'e'; MAX_DEPTH]);
        assert!(decode(&ok).is_ok());
    }

    #[test]
    fn roundtrip_canonical() {
        let inputs: &[&[u8]] = &[
            b"i0e",
            b"i-42e",
            b"4:spam",
            b"0:",
            b"l4:spami42ee",
            b"d3:bar4:spam3:fooi42ee",
            b"d4:infod6:lengthi10e4:name1:aee",
        ];
        for &input in inputs {
            assert_eq!(encode(&decode(input).unwrap()), input);
        }
    }

    #[test]
    fn span_returns_original_bytes() {
        // `info` has unsorted keys; the span must be the bytes as written.
        let data = b"d8:announce3:url4:infod4:name1:a6:lengthi10eee";
        let span = dict_value_span(data, b"info").unwrap().unwrap();
        assert_eq!(&data[span], b"d4:name1:a6:lengthi10ee");
        assert_eq!(dict_value_span(data, b"missing").unwrap(), None);
    }

    #[test]
    fn span_validates_input() {
        assert!(dict_value_span(b"d4:infodee", b"info").is_ok());
        assert!(dict_value_span(b"d4:infode", b"info").is_err());
        assert!(dict_value_span(b"d4:infodeex", b"info").is_err());
        assert!(dict_value_span(b"l4:infoe", b"info").is_err());
    }

    #[test]
    fn decode_prefix_reports_consumed() {
        let (v, n) = decode_prefix(b"d1:ai1eeRAWDATA").unwrap();
        assert_eq!(v.get("a").unwrap().as_int(), Some(1));
        assert_eq!(n, 8);
    }
}
