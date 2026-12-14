use crate::limits::{MAX_TOKEN_BUFFER, MAX_TOKENS};

/// Returns the portion of an input visible to a C string consumer.
pub(super) fn c_str(input: &[u8]) -> &[u8] {
    input.split(|&byte| byte == 0).next().unwrap_or_default()
}

/// Checks the expression limits independently of tokenization.
// rbus src/rtmessage/rtRoutingTree.c:115
pub(super) fn validate(expr: &[u8]) -> bool {
    expr.len() <= MAX_TOKEN_BUFFER
        && expr.iter().filter(|&&byte| byte == b'.').count() <= MAX_TOKENS
        && !expr.windows(2).any(|pair| pair == b"..")
}

/// Splits an expression, accounting for each token's terminating byte.
// rbus src/rtmessage/rtRoutingTree.c:147
pub(super) fn tokenize(expr: &[u8]) -> Option<Vec<&[u8]>> {
    let mut tokens = Vec::new();
    let mut storage = 0;
    let mut remaining = expr;
    while !remaining.is_empty() {
        let end = remaining
            .iter()
            .position(|&byte| byte == b'.')
            .unwrap_or(remaining.len());
        let token = &remaining[..end];
        storage += token.len() + 1;
        if tokens.len() == MAX_TOKENS || storage > MAX_TOKEN_BUFFER {
            return None;
        }
        tokens.push(token);
        remaining = if end < remaining.len() {
            &remaining[end + 1..]
        } else {
            &[]
        };
    }
    Some(tokens)
}

#[cfg(test)]
mod tests {
    use super::{c_str, tokenize, validate};

    #[test]
    fn s5_3_token_examples() {
        assert_eq!(tokenize(b""), Some(vec![]));
        assert_eq!(tokenize(b"a."), Some(vec![b"a".as_slice()]));
        assert_eq!(tokenize(b"."), Some(vec![b"".as_slice()]));
        assert_eq!(tokenize(b".a"), Some(vec![b"".as_slice(), b"a"]));
        assert_eq!(tokenize(b"a..b"), Some(vec![b"a".as_slice(), b"", b"b"]));
        assert!(!validate(b"a..b"));
        assert!(validate(b".a"));
    }

    #[test]
    fn s5_3_token_and_dot_limits() {
        let thirty_two = vec![b"a".as_slice(); 32].join(&b'.');
        let thirty_three = vec![b"a".as_slice(); 33].join(&b'.');
        assert!(validate(&thirty_two));
        assert_eq!(tokenize(&thirty_two).unwrap().len(), 32);
        assert!(validate(&thirty_three));
        assert!(tokenize(&thirty_three).is_none());
        let trailing = b"a.".repeat(32);
        assert!(validate(&trailing));
        assert_eq!(tokenize(&trailing).unwrap().len(), 32);
        assert!(!validate(&b"a.".repeat(33)));
        assert!(tokenize(&[b'.'; 33]).is_none());
    }

    #[test]
    fn s5_3_buffer_boundaries() {
        for len in [511, 512, 513] {
            let plain = vec![b'a'; len];
            assert_eq!(validate(&plain), len <= 512);
            assert_eq!(tokenize(&plain).is_some(), len <= 511);
            let mut trailing = vec![b'a'; len - 1];
            trailing.push(b'.');
            assert_eq!(validate(&trailing), len <= 512);
            assert_eq!(tokenize(&trailing).is_some(), len <= 512);
        }
        let mut empty_token = vec![b'a'; 511];
        empty_token.insert(0, b'.');
        assert!(validate(&empty_token));
        assert!(tokenize(&empty_token).is_none());
    }

    #[test]
    fn s5_3_nul_cutting() {
        assert_eq!(c_str(b"a.b\0ignored"), b"a.b");
        assert_eq!(c_str(b"\0ignored"), b"");
        assert_eq!(c_str(b"no nul"), b"no nul");
        assert_eq!(tokenize(c_str(b"a.\0.b")), Some(vec![b"a".as_slice()]));
        assert!(validate(c_str(b"a\0..")));
    }
}
