/// An ordered broker reply with cJSON-compatible compact encoding.
pub(crate) struct Reply {
    members: Vec<Member>,
    first_members: Vec<(&'static str, usize)>,
    encoded_len: usize,
}

/// A JSON object member stored in insertion order.
struct Member {
    key: &'static str,
    value: Value,
}

/// A supported reply value.
enum Value {
    Int(i32),
    Strings(Vec<Vec<u8>>),
}

impl Reply {
    /// Creates an empty reply object.
    pub(crate) fn new() -> Self {
        Self {
            members: Vec::new(),
            first_members: Vec::new(),
            encoded_len: 2,
        }
    }

    /// Appends a number member, preserving duplicate keys and insertion order.
    pub(crate) fn add_int(&mut self, key: &'static str, value: i32) {
        let key_len = quoted_len(key.as_bytes());
        let number_len = value.to_string().len();
        self.encoded_len += member_prefix_len(self.members.is_empty()) + key_len + 1 + number_len;
        if self.first_index(key).is_none() {
            self.first_members.push((key, self.members.len()));
        }
        self.members.push(Member {
            key,
            value: Value::Int(value),
        });
    }

    /// Appends a NUL-terminated byte string to the first case-insensitive matching array,
    /// creating that array at the end when no matching member exists.
    pub(crate) fn add_string(&mut self, key: &'static str, value: &[u8]) {
        let value = value
            .split(|byte| *byte == 0)
            .next()
            .unwrap_or_default()
            .to_vec();
        let value_len = quoted_len(&value);
        if let Some(index) = self.first_index(key) {
            match &mut self.members[index].value {
                Value::Strings(values) => {
                    self.encoded_len += usize::from(!values.is_empty()) + value_len;
                    values.push(value);
                }
                // cJSON's lookup may find a non-array member; adding to that item is
                // unsupported by the discovery writer, so leave it intact.
                Value::Int(_) => {}
            }
        } else {
            self.encoded_len += member_prefix_len(self.members.is_empty())
                + quoted_len(key.as_bytes())
                + 1
                + 2
                + value_len;
            self.first_members.push((key, self.members.len()));
            self.members.push(Member {
                key,
                value: Value::Strings(vec![value]),
            });
        }
    }

    fn first_index(&self, key: &str) -> Option<usize> {
        self.first_members
            .iter()
            .find(|(existing, _)| existing.eq_ignore_ascii_case(key))
            .map(|(_, index)| *index)
    }

    /// Returns the exact byte length of the compact encoding.
    pub(crate) fn encoded_len(&self) -> usize {
        self.encoded_len
    }

    /// Encodes the reply as compact JSON without a trailing NUL byte.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut output = Vec::with_capacity(self.encoded_len);
        output.push(b'{');
        for (index, member) in self.members.iter().enumerate() {
            if index != 0 {
                output.push(b',');
            }
            encode_string(member.key.as_bytes(), &mut output);
            output.push(b':');
            match &member.value {
                Value::Int(value) => output.extend_from_slice(value.to_string().as_bytes()),
                Value::Strings(values) => {
                    output.push(b'[');
                    for (index, value) in values.iter().enumerate() {
                        if index != 0 {
                            output.push(b',');
                        }
                        encode_string(value, &mut output);
                    }
                    output.push(b']');
                }
            }
        }
        output.push(b'}');
        output
    }
}

fn member_prefix_len(first: bool) -> usize {
    if first { 0 } else { 1 }
}

fn quoted_len(bytes: &[u8]) -> usize {
    2 + bytes
        .iter()
        .map(|byte| match byte {
            b'"' | b'\\' | b'\x08' | b'\x0c' | b'\n' | b'\r' | b'\t' => 2,
            0x00..=0x1f => 6,
            _ => 1,
        })
        .sum::<usize>()
}

fn encode_string(bytes: &[u8], output: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    output.push(b'"');
    for &byte in bytes {
        match byte {
            b'"' => output.extend_from_slice(b"\\\""),
            b'\\' => output.extend_from_slice(b"\\\\"),
            b'\x08' => output.extend_from_slice(b"\\b"),
            b'\x0c' => output.extend_from_slice(b"\\f"),
            b'\n' => output.extend_from_slice(b"\\n"),
            b'\r' => output.extend_from_slice(b"\\r"),
            b'\t' => output.extend_from_slice(b"\\t"),
            0x00..=0x1f => {
                output.extend_from_slice(b"\\u00");
                output.push(HEX[(byte >> 4) as usize]);
                output.push(HEX[(byte & 0x0f) as usize]);
            }
            _ => output.push(byte),
        }
    }
    output.push(b'"');
}

#[cfg(test)]
mod tests {
    use super::Reply;

    fn assert_len(reply: &Reply) {
        assert_eq!(reply.encoded_len(), reply.encode().len());
    }

    #[test]
    fn duplicate_keys_remain_ordered_and_items_position_is_fixed() {
        let mut reply = Reply::new();
        assert_len(&reply);
        reply.add_int("result", 0);
        assert_len(&reply);
        reply.add_int("count", 2);
        assert_len(&reply);
        reply.add_string("items", b"first");
        assert_len(&reply);
        reply.add_int("count", 3);
        assert_len(&reply);
        reply.add_string("ITEMS", b"second");
        assert_len(&reply);
        assert_eq!(
            reply.encode(),
            br#"{"result":0,"count":2,"items":["first","second"],"count":3}"#
        );
    }

    #[test]
    fn many_duplicate_members_and_strings() {
        let mut reply = Reply::new();
        for _ in 0..200_000 {
            reply.add_int("count", 1);
        }
        for _ in 0..200_000 {
            reply.add_string("items", b"value");
        }
        assert_len(&reply);
    }

    #[test]
    fn empty_reply_has_no_items_member() {
        let reply = Reply::new();
        assert_eq!(reply.encode(), b"{}");
        assert_len(&reply);
    }

    #[test]
    fn escapes_all_required_bytes_and_preserves_other_bytes() {
        let mut reply = Reply::new();
        let value = [
            b'"', b'\\', 0x08, 0x0c, b'\n', b'\r', b'\t', 0x01, 0x1f, b'/', 0x7f, 0x80,
        ];
        reply.add_string("k\n", &value);
        assert_eq!(
            reply.encode(),
            b"{\"k\\n\":[\"\\\"\\\\\\b\\f\\n\\r\\t\\u0001\\u001f/\x7f\x80\"]}"
        );
        assert_len(&reply);
    }

    #[test]
    fn string_value_is_cut_at_first_nul() {
        let mut reply = Reply::new();
        reply.add_string("items", b"before\0after");
        assert_eq!(reply.encode(), br#"{"items":["before"]}"#);
        assert_len(&reply);
    }

    #[test]
    fn string_added_to_integer_member_does_not_panic_or_change_it() {
        let mut reply = Reply::new();
        reply.add_int("items", 4);
        reply.add_string("ITEMS", b"ignored");
        assert_eq!(reply.encode(), br#"{"items":4}"#);
        assert_len(&reply);
    }
}
