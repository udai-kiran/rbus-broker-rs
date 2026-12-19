//! A reader with cJSON 1.7.19 semantics for broker request bodies (plan 5.2).

/// A parsed JSON value, preserving object order and duplicate keys.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// A null value.
    Null,
    /// A false value.
    False,
    /// A true value.
    True,
    /// A floating-point number.
    Number(f64),
    /// Decoded string bytes, truncated at the first NUL.
    String(Vec<u8>),
    /// An ordered array.
    Array(Vec<Value>),
    /// Ordered members, with duplicate and NUL-truncated keys retained.
    Object(Vec<(Vec<u8>, Value)>),
}

/// Maximum number of nested arrays and objects.
pub const NESTING_LIMIT: usize = 1000;

impl Value {
    /// cJSON_GetObjectItem: first member whose key equals `name`, ignoring ASCII case. None for non-objects.
    pub fn get_object_item(&self, name: &[u8]) -> Option<&Value> {
        match self {
            Self::Object(members) => members
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value),
            _ => None,
        }
    }

    /// Reads a child by position, including object member values.
    // rbus src/rtmessage/rtMessage.c:640-653
    pub(crate) fn child(&self, index: usize) -> Option<&Value> {
        match self {
            Self::Array(values) => values.get(index),
            Self::Object(values) => values.get(index).map(|(_, value)| value),
            _ => None,
        }
    }

    /// cJSON's valueint.
    pub fn valueint(&self) -> i32 {
        // rbus src/rtmessage/rtMessage.c:390 reads cJSON's valueint.
        match self {
            Self::True => 1,
            Self::Number(n) if *n >= 2147483647.0 => i32::MAX,
            Self::Number(n) if *n <= -2147483648.0 => i32::MIN,
            Self::Number(n) => *n as i32,
            _ => 0,
        }
    }

    /// cJSON's valuestring: Some only for strings.
    pub fn valuestring(&self) -> Option<&[u8]> {
        match self {
            Self::String(bytes) => Some(bytes),
            _ => None,
        }
    }
}

enum Frame {
    Array(Vec<Value>),
    Object(Vec<(Vec<u8>, Value)>, Vec<u8>),
}

struct Reader<'a> {
    input: &'a [u8],
    pos: usize,
}
impl Reader<'_> {
    fn peek(&self) -> Option<u8> {
        self.input.get(self.pos).copied()
    }
    fn whitespace(&mut self) {
        while self.peek().is_some_and(|b| b <= 0x20) {
            self.pos += 1;
        }
    }
    fn take(&mut self, b: u8) -> bool {
        if self.peek() == Some(b) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn hex4(&mut self, end: usize) -> Option<u32> {
        if end.checked_sub(self.pos)? < 4 {
            return None;
        }
        let mut value = 0;
        let mut valid = true;
        for _ in 0..4 {
            let b = *self.input.get(self.pos)?;
            self.pos += 1;
            let digit = match b {
                b'0'..=b'9' => Some(b - b'0'),
                b'a'..=b'f' => Some(b - b'a' + 10),
                b'A'..=b'F' => Some(b - b'A' + 10),
                _ => None,
            };
            if let Some(d) = digit {
                value = value * 16 + u32::from(d);
            } else {
                valid = false;
            }
        }
        Some(if valid { value } else { 0 })
    }
    fn string(&mut self) -> Option<Vec<u8>> {
        if !self.take(b'"') {
            return None;
        }
        let start = self.pos;
        let mut end = start;
        loop {
            match *self.input.get(end)? {
                b'"' => break,
                b'\\' => {
                    end = end.checked_add(2)?;
                    if end > self.input.len() {
                        return None;
                    }
                }
                _ => end += 1,
            }
        }
        let mut out = Vec::new();
        while self.pos < end {
            let b = *self.input.get(self.pos)?;
            self.pos += 1;
            if b != b'\\' {
                out.push(b);
                continue;
            }
            let escaped = *self.input.get(self.pos)?;
            self.pos += 1;
            match escaped {
                b'b' => out.push(8),
                b'f' => out.push(12),
                b'n' => out.push(10),
                b'r' => out.push(13),
                b't' => out.push(9),
                b'"' | b'\\' | b'/' => out.push(escaped),
                b'u' => {
                    let mut code = self.hex4(end)?;
                    if (0xdc00..=0xdfff).contains(&code) {
                        return None;
                    }
                    if (0xd800..=0xdbff).contains(&code) {
                        if end.checked_sub(self.pos)? < 6 || !self.take(b'\\') || !self.take(b'u') {
                            return None;
                        }
                        let low = self.hex4(end)?;
                        if !(0xdc00..=0xdfff).contains(&low) {
                            return None;
                        }
                        code = 0x10000 + ((code & 0x3ff) << 10) + (low & 0x3ff);
                    }
                    let ch = char::from_u32(code)?;
                    let mut buf = [0; 4];
                    out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                }
                _ => return None,
            }
        }
        self.pos = end + 1;
        if let Some(nul) = out.iter().position(|b| *b == 0) {
            out.truncate(nul);
        }
        Some(out)
    }
    fn number(&mut self) -> Option<Value> {
        let start = self.pos;
        self.take(b'-');
        let mut digits = 0;
        while self.peek().is_some_and(|b| b.is_ascii_digit()) {
            self.pos += 1;
            digits += 1;
        }
        if self.take(b'.') {
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
                digits += 1;
            }
        }
        if digits == 0 {
            return None;
        }
        let exponent = self.pos;
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            let first = self.pos;
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
            }
            if self.pos == first {
                self.pos = exponent;
            }
        }
        let text = std::str::from_utf8(self.input.get(start..self.pos)?).ok()?;
        text.parse().ok().map(Value::Number)
    }
    fn literal(&mut self, bytes: &[u8], value: Value) -> Option<Value> {
        if self.input.get(self.pos..)?.starts_with(bytes) {
            self.pos += bytes.len();
            Some(value)
        } else {
            None
        }
    }
    fn key(&mut self) -> Option<Vec<u8>> {
        self.whitespace();
        let key = self.string()?;
        self.whitespace();
        if !self.take(b':') {
            return None;
        }
        self.whitespace();
        Some(key)
    }
}

/// Parses a request payload as rtMessage_FromBytes does.
pub fn parse(payload: &[u8]) -> Option<Value> {
    // rbus src/rtmessage/rtMessage.c:127 parses the payload with cJSON_Parse.
    let end = payload
        .iter()
        .position(|b| *b == 0)
        .unwrap_or(payload.len());
    let mut reader = Reader {
        input: payload.get(..end)?,
        pos: 0,
    };
    if reader.input.starts_with(&[0xef, 0xbb, 0xbf]) {
        reader.pos = 3;
    }
    reader.whitespace();
    let mut stack = Vec::new();
    let mut completed: Option<Value> = None;
    loop {
        if let Some(mut value) = completed.take() {
            loop {
                let Some(frame) = stack.pop() else {
                    return Some(value);
                };
                reader.whitespace();
                match frame {
                    Frame::Array(mut items) => {
                        items.push(value);
                        if reader.take(b']') {
                            value = Value::Array(items);
                        } else if reader.take(b',') {
                            reader.whitespace();
                            stack.push(Frame::Array(items));
                            break;
                        } else {
                            return None;
                        }
                    }
                    Frame::Object(mut members, key) => {
                        members.push((key, value));
                        if reader.take(b'}') {
                            value = Value::Object(members);
                        } else if reader.take(b',') {
                            let key = reader.key()?;
                            stack.push(Frame::Object(members, key));
                            break;
                        } else {
                            return None;
                        }
                    }
                }
            }
            continue;
        }
        completed = match reader.peek()? {
            b'n' => reader.literal(b"null", Value::Null),
            b'f' => reader.literal(b"false", Value::False),
            b't' => reader.literal(b"true", Value::True),
            b'"' => reader.string().map(Value::String),
            b'-' | b'0'..=b'9' => reader.number(),
            b'[' | b'{' => {
                if stack.len() >= NESTING_LIMIT {
                    return None;
                }
                let object = reader.take(b'{');
                if !object {
                    reader.pos += 1;
                }
                reader.whitespace();
                if reader.take(if object { b'}' } else { b']' }) {
                    Some(if object {
                        Value::Object(Vec::new())
                    } else {
                        Value::Array(Vec::new())
                    })
                } else {
                    if object {
                        let key = reader.key()?;
                        stack.push(Frame::Object(Vec::new(), key));
                    } else {
                        stack.push(Frame::Array(Vec::new()));
                    }
                    continue;
                }
            }
            _ => return None,
        };
        completed.as_ref()?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // cJSON_GetObjectItem compares keys case-insensitively and returns the first match;
    // rbus src/rtmessage/rtMessage.c:390 reads fields through it.
    #[test]
    fn s5_2_field_lookup_case_insensitive_first_match() {
        let value = parse(br#"{"ADD":1,"Topic":"A","ROUTE_ID":7}"#).unwrap();
        assert_eq!(value.get_object_item(b"add").map(Value::valueint), Some(1));
        assert_eq!(
            value.get_object_item(b"topic").and_then(Value::valuestring),
            Some(b"A".as_slice())
        );
        assert_eq!(
            value.get_object_item(b"route_id").map(Value::valueint),
            Some(7)
        );

        let value = parse(br#"{"add":1,"Add":2,"ADD":3}"#).unwrap();
        assert_eq!(value.get_object_item(b"add").map(Value::valueint), Some(1));
        assert_eq!(value.get_object_item(b"ADD").map(Value::valueint), Some(1));

        let value = parse(br#"{"topic":"first","TOPIC":"second"}"#).unwrap();
        assert_eq!(
            value.get_object_item(b"topic").and_then(Value::valuestring),
            Some(b"first".as_slice())
        );

        let value = parse(br#"{"addx":1}"#).unwrap();
        assert!(value.get_object_item(b"add").is_none());
        let value = parse(br#"{"ad":1}"#).unwrap();
        assert!(value.get_object_item(b"add").is_none());

        let value = parse(r#"{"Ädd":1}"#.as_bytes()).unwrap();
        assert!(value.get_object_item(b"add").is_none());

        let value = parse(br#"[{"add":1}]"#).unwrap();
        assert!(value.get_object_item(b"add").is_none());
        let value = parse(b"5").unwrap();
        assert!(value.get_object_item(b"add").is_none());
    }

    fn check(body: &[u8], expected: &str) {
        let result = parse(body);
        if expected == "fail" {
            assert!(result.is_none(), "body: {body:?}");
            return;
        }
        let value = result.expect("expected valid input");
        let add = value.get_object_item(b"add").map(Value::valueint);
        let route = value.get_object_item(b"route_id").map(Value::valueint);
        let topic = value.get_object_item(b"topic").map(Value::valuestring);
        let number = |v: Option<i32>| v.map_or_else(|| "absent".to_owned(), |n| n.to_string());
        let topic = match topic {
            None => "absent".to_owned(),
            Some(None) => "null".to_owned(),
            Some(Some([])) => "-".to_owned(),
            Some(Some(s)) => s.iter().map(|b| format!("{b:02x}")).collect(),
        };
        assert_eq!(
            format!(
                "ok add={} topic={} route_id={}",
                number(add),
                topic,
                number(route)
            ),
            expected,
            "body: {body:?}"
        );
    }
    #[test]
    fn oracle_cases() {
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 65,
                46, 66, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 55, 125,
            ],
            "ok add=1 topic=412e42 route_id=7",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 43, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34,
                65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "fail",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 46, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34,
                65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "fail",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 45, 46, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58,
                34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=0 topic=41 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 46, 57, 44, 34, 116, 111, 112, 105, 99, 34, 58,
                34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=41 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 116, 114, 117, 101, 44, 34, 116, 111, 112, 105, 99,
                34, 58, 34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=41 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 102, 97, 108, 115, 101, 44, 34, 116, 111, 112, 105,
                99, 34, 58, 34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49,
                125,
            ],
            "ok add=0 topic=41 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 110, 117, 108, 108, 44, 34, 116, 111, 112, 105, 99,
                34, 58, 34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=0 topic=41 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 34, 49, 34, 44, 34, 116, 111, 112, 105, 99, 34, 58,
                34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=0 topic=41 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 48, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34,
                65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=41 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 46, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34,
                65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=41 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 101, 52, 48, 48, 44, 34, 116, 111, 112, 105, 99,
                34, 58, 34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 45, 49,
                125,
            ],
            "ok add=2147483647 topic=41 route_id=-1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 45, 49, 101, 52, 48, 48, 44, 34, 116, 111, 112, 105,
                99, 34, 58, 34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 52,
                50, 57, 52, 57, 54, 55, 50, 57, 53, 125,
            ],
            "ok add=-2147483648 topic=41 route_id=2147483647",
        );
        check(
            &[
                123, 34, 65, 68, 68, 34, 58, 49, 44, 34, 84, 111, 112, 105, 99, 34, 58, 34, 65, 34,
                44, 34, 82, 79, 85, 84, 69, 95, 73, 68, 34, 58, 50, 125,
            ],
            "ok add=1 topic=41 route_id=2",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 97, 100, 100, 34, 58, 48, 44, 34, 116,
                111, 112, 105, 99, 34, 58, 34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105,
                100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=41 route_id=1",
        );
        check(
            &[
                123, 34, 65, 68, 68, 92, 117, 48, 48, 48, 48, 120, 34, 58, 49, 44, 34, 97, 100,
                100, 34, 58, 48, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 65, 34, 44, 34, 114,
                111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=41 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 65,
                92, 117, 48, 48, 48, 48, 66, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34,
                58, 49, 125,
            ],
            "ok add=1 topic=41 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92,
                117, 90, 90, 90, 90, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49,
                125,
            ],
            "ok add=1 topic=- route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 240,
                159, 152, 128, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=f09f9880 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92,
                117, 100, 56, 51, 100, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58,
                49, 125,
            ],
            "fail",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 53, 44,
                34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=null route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 65,
                34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125, 32, 106, 117,
                110, 107,
            ],
            "ok add=1 topic=41 route_id=1",
        );
        check(
            &[91, 49, 44, 50, 93],
            "ok add=absent topic=absent route_id=absent",
        );
        check(&[53], "ok add=absent topic=absent route_id=absent");
        check(&[], "fail");
        check(
            &[
                239, 187, 191, 123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99,
                34, 58, 34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=41 route_id=1",
        );
        check(
            &[
                123, 1, 34, 97, 100, 100, 34, 58, 49, 44, 31, 34, 116, 111, 112, 105, 99, 34, 58,
                34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=41 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 255,
                34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=ff route_id=1",
        );
        check(&[123, 34, 97, 100, 100, 34, 58, 49], "fail");
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 65,
                34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 46, 53, 101, 49,
                125,
            ],
            "ok add=1 topic=41 route_id=15",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 50, 49, 52, 55, 52, 56, 51, 54, 52, 56, 44, 34, 116,
                111, 112, 105, 99, 34, 58, 34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105,
                100, 34, 58, 45, 50, 49, 52, 55, 52, 56, 51, 54, 52, 57, 125,
            ],
            "ok add=2147483647 topic=41 route_id=-2147483648",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 65,
                34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125, 0, 103, 97,
                114, 98, 97, 103, 101,
            ],
            "ok add=1 topic=41 route_id=1",
        );
        check(&[0], "fail");
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92,
                98, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=08 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92,
                102, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=0c route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92,
                110, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=0a route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92,
                114, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=0d route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92,
                116, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=09 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92,
                34, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=22 route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92,
                92, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=5c route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92,
                47, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=1 topic=2f route_id=1",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92,
                120, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "fail",
        );
        check(&[34, 97, 98, 99], "fail");
        check(&[34, 97, 98, 99, 92], "fail");
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 101, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34,
                65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "fail",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 45, 44, 34, 116, 111, 112, 105, 99, 34, 58, 34, 65,
                34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "fail",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 46, 53, 46, 51, 44, 34, 116, 111, 112, 105, 99,
                34, 58, 34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "fail",
        );
        check(
            &[
                123, 34, 97, 100, 100, 34, 58, 49, 101, 43, 50, 44, 34, 116, 111, 112, 105, 99, 34,
                58, 34, 65, 34, 44, 34, 114, 111, 117, 116, 101, 95, 105, 100, 34, 58, 49, 125,
            ],
            "ok add=100 topic=41 route_id=1",
        );
        check(&[91, 49, 44, 93], "fail");
        check(&[123, 34, 97, 34, 58, 49, 44, 125], "fail");
        check(&[123, 125], "ok add=absent topic=absent route_id=absent");
        check(&[110, 117, 108], "fail");
        check(
            &[110, 117, 108, 108],
            "ok add=absent topic=absent route_id=absent",
        );
        check(
            &[116, 114, 117, 101, 32, 106, 117, 110, 107],
            "ok add=absent topic=absent route_id=absent",
        );
        check(
            &[
                123, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92, 117, 48, 48, 52, 49, 34, 125,
            ],
            "ok add=absent topic=41 route_id=absent",
        );
        check(
            &[
                123, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92, 117, 48, 48, 101, 57, 34, 125,
            ],
            "ok add=absent topic=c3a9 route_id=absent",
        );
        check(
            &[
                123, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92, 117, 50, 48, 97, 99, 34, 125,
            ],
            "ok add=absent topic=e282ac route_id=absent",
        );
        check(
            &[
                123, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92, 117, 100, 99, 48, 48, 34, 125,
            ],
            "fail",
        );
        check(
            &[
                123, 34, 116, 111, 112, 105, 99, 34, 58, 34, 92, 117, 100, 56, 51, 100, 65, 34, 125,
            ],
            "fail",
        );
        check(
            &[
                32, 9, 123, 32, 10, 32, 34, 97, 100, 100, 34, 32, 9, 58, 32, 10, 32, 49, 32, 9, 44,
                32, 10, 32, 34, 116, 111, 112, 105, 99, 34, 32, 58, 32, 34, 65, 34, 32, 44, 32, 34,
                114, 111, 117, 116, 101, 95, 105, 100, 34, 32, 58, 32, 49, 32, 10, 32, 125,
            ],
            "ok add=1 topic=41 route_id=1",
        );
        check(&[123, 49, 58, 50, 125], "fail");
        check(&[123, 34, 97, 34, 32, 49, 125], "fail");
    }
    #[test]
    fn nesting_limit() {
        for (depth, expected) in [(1000, true), (1001, false)] {
            let mut body = vec![b'['; depth];
            body.extend(vec![b']'; depth]);
            let result = parse(&body);
            assert_eq!(result.is_some(), expected);
            if let Some(value) = result {
                assert_eq!(value.get_object_item(b"add"), None);
                assert_eq!(value.get_object_item(b"topic"), None);
                assert_eq!(value.get_object_item(b"route_id"), None);
            }
        }
    }
}
