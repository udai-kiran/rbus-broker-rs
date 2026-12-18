use bytes::{BufMut, Bytes, BytesMut};

use super::{
    FIXED_HEADER_LEN, FIXED_HEADER_LEN_ROUNDTRIP, Flags, FrameDecoder, Header, MARKER,
    MAX_TOPIC_LEN, VERSION, parse_header,
};
use crate::error::{Error, Result};

/// A frame header whose topics are raw bytes. Encoding and decoding stop each
/// topic at its first NUL, matching the broker's C string handling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawHeader {
    /// Per-connection sequence number echoed in responses.
    pub seq: u32,
    /// Header flag bits.
    pub flags: Flags,
    /// Route ID that the broker sets when forwarding the message.
    pub control_data: u32,
    /// Destination topic bytes.
    pub topic: Bytes,
    /// Reply topic bytes, typically the sender's inbox.
    pub reply_topic: Bytes,
    /// Optional round-trip timestamps T1 through T5.
    pub roundtrip: Option<[u64; 5]>,
}

impl RawHeader {
    /// Size of the encoded header, counting each topic up to its first NUL.
    pub fn encoded_len(&self) -> usize {
        self.len_with_topics(before_nul(&self.topic), before_nul(&self.reply_topic))
    }

    fn len_with_topics(&self, topic: &[u8], reply_topic: &[u8]) -> usize {
        let fixed = if self.roundtrip.is_some() {
            FIXED_HEADER_LEN_ROUNDTRIP
        } else {
            FIXED_HEADER_LEN
        };
        fixed + topic.len() + reply_topic.len()
    }

    /// Appends the encoded header for a payload of `payload_len` bytes.
    /// Each topic must be shorter than [`MAX_TOPIC_LEN`] after NUL truncation.
    pub fn encode_into(&self, payload_len: usize, out: &mut impl BufMut) -> Result<()> {
        let topic = before_nul(&self.topic);
        let reply_topic = before_nul(&self.reply_topic);
        for bytes in [topic, reply_topic] {
            if bytes.len() >= MAX_TOPIC_LEN {
                return Err(Error::TopicTooLong(bytes.len()));
            }
        }
        let payload_len = u32::try_from(payload_len).map_err(|_| Error::PayloadTooLarge {
            len: payload_len,
            max: u32::MAX as usize,
        })?;
        out.put_u16(MARKER);
        out.put_u16(VERSION);
        out.put_u16(self.len_with_topics(topic, reply_topic) as u16);
        out.put_u32(self.seq);
        out.put_u32(self.flags.0);
        out.put_u32(self.control_data);
        out.put_u32(payload_len);
        for bytes in [topic, reply_topic] {
            out.put_u32(bytes.len() as u32);
            out.put_slice(bytes);
        }
        if let Some(ts) = self.roundtrip {
            for t in ts {
                out.put_u64(t);
            }
        }
        out.put_u16(MARKER);
        Ok(())
    }

    /// Decodes a complete header and returns it with the announced payload
    /// length. Validates each topic's full length on the wire, then keeps only
    /// the bytes before its first NUL.
    pub fn decode(bytes: &[u8]) -> Result<(Self, usize)> {
        let parsed = parse_header(bytes)?;
        let header = Self {
            seq: parsed.seq,
            flags: parsed.flags,
            control_data: parsed.control_data,
            topic: Bytes::copy_from_slice(before_nul(&bytes[parsed.topic])),
            reply_topic: Bytes::copy_from_slice(before_nul(&bytes[parsed.reply_topic])),
            roundtrip: parsed.roundtrip,
        };
        Ok((header, parsed.payload_len))
    }
}

fn before_nul(bytes: &[u8]) -> &[u8] {
    bytes.split(|&byte| byte == 0).next().unwrap_or_default()
}

impl From<&Header> for RawHeader {
    /// Copies the string bytes, including any embedded NULs. Encoding the result
    /// cuts each topic at its first NUL.
    fn from(header: &Header) -> Self {
        Self {
            seq: header.seq,
            flags: header.flags,
            control_data: header.control_data,
            topic: Bytes::copy_from_slice(header.topic.as_bytes()),
            reply_topic: Bytes::copy_from_slice(header.reply_topic.as_bytes()),
            roundtrip: header.roundtrip,
        }
    }
}

/// A complete message with raw topic bytes and a payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawFrame {
    /// The frame header with raw topic bytes.
    pub header: RawHeader,
    /// The payload. Decoded payloads share the receive buffer.
    pub payload: Bytes,
}

impl RawFrame {
    /// Creates a frame from a raw header and payload.
    pub fn new(header: RawHeader, payload: impl Into<Bytes>) -> Self {
        Self {
            header,
            payload: payload.into(),
        }
    }

    /// Encodes a frame for sending. An empty payload is rejected because
    /// rtrouted waits for more data before dispatching such frames.
    pub fn encode(&self) -> Result<Bytes> {
        if self.payload.is_empty() {
            return Err(Error::EmptyPayload);
        }
        self.encode_unchecked()
    }

    /// Encodes a frame, allowing empty payloads such as undeliverable replies.
    pub fn encode_unchecked(&self) -> Result<Bytes> {
        let mut out = BytesMut::with_capacity(self.header.encoded_len() + self.payload.len());
        self.header.encode_into(self.payload.len(), &mut out)?;
        out.put_slice(&self.payload);
        Ok(out.freeze())
    }
}

impl FrameDecoder {
    /// Returns the next complete frame with raw topics, or `None` if more
    /// bytes are needed. Like [`Self::next_frame`], it enforces the payload
    /// limit. After an error, drop the connection because the stream is out
    /// of sync.
    pub fn next_raw_frame(&mut self) -> Result<Option<RawFrame>> {
        Ok(self
            .next_parts(RawHeader::decode)?
            .map(|(header, payload)| RawFrame { header, payload }))
    }
}

#[cfg(test)]
mod tests {
    use std::mem::discriminant;

    use proptest::prelude::*;

    use super::*;
    use crate::Limits;
    use crate::frame::{Frame, be_u16, be_u32};

    #[test]
    fn non_utf8_topic_survives_reencoding() {
        let mut bytes = Frame::new(Header::new(3, Flags::REQUEST, "abc", ""), b"x".as_slice())
            .encode()
            .unwrap()
            .to_vec();
        bytes[26..29].copy_from_slice(&[0xff, 0xfe, b'a']);
        let (raw, payload_len) = RawHeader::decode(&bytes).unwrap();
        let (text, _) = Header::decode(&bytes).unwrap();
        assert_eq!(&raw.topic[..], &[0xff, 0xfe, b'a']);
        assert_eq!(text.topic, "\u{fffd}\u{fffd}a");
        let mut out = Vec::new();
        raw.encode_into(payload_len, &mut out).unwrap();
        assert_eq!(out, bytes[..bytes.len() - payload_len]);
    }

    #[test]
    fn nul_topics_use_the_prefix_lengths_when_encoded() {
        let text = Header::new(3, Flags::REQUEST, "ab\0cd", "\0ef");
        let converted = RawHeader::from(&text);
        assert_eq!(&converted.topic[..], b"ab\0cd");
        assert_eq!(&converted.reply_topic[..], b"\0ef");

        let mut wire = Vec::new();
        text.encode_into(1, &mut wire).unwrap();
        assert_eq!(Header::decode(&wire).unwrap().0, text);
        let (raw, payload_len) = RawHeader::decode(&wire).unwrap();
        assert_eq!(&raw.topic[..], b"ab");
        assert!(raw.reply_topic.is_empty());

        let mut out = Vec::new();
        raw.encode_into(payload_len, &mut out).unwrap();
        assert_eq!(converted.encoded_len(), FIXED_HEADER_LEN + 2);
        assert_eq!(out.len(), converted.encoded_len());
        assert_eq!(usize::from(be_u16(&out, 4)), out.len());
        assert_eq!(be_u32(&out, 22), 2);
        assert_eq!(be_u32(&out, 28), 0);
        let mut converted_out = Vec::new();
        converted
            .encode_into(payload_len, &mut converted_out)
            .unwrap();
        assert_eq!(out, converted_out);
    }

    #[test]
    fn encode_checks_the_topic_limit_after_nul_truncation() {
        let mut frame = RawFrame::new(
            RawHeader::from(&Header::new(1, Flags::NONE, "", "")),
            Bytes::new(),
        );
        let mut topic = vec![b'a'; MAX_TOPIC_LEN - 1];
        topic.extend_from_slice(b"\0more");
        frame.header.reply_topic = topic.into();
        assert!(matches!(frame.encode(), Err(Error::EmptyPayload)));
        let bytes = frame.encode_unchecked().unwrap();
        assert_eq!(bytes.len(), FIXED_HEADER_LEN + MAX_TOPIC_LEN - 1);
        assert_eq!(
            RawHeader::decode(&bytes).unwrap().0.reply_topic.len(),
            MAX_TOPIC_LEN - 1
        );
        frame.header.reply_topic = vec![b'a'; MAX_TOPIC_LEN].into();
        assert!(matches!(
            frame.encode_unchecked(),
            Err(Error::TopicTooLong(256))
        ));

        let mut oversized_wire_topic = bytes.to_vec();
        oversized_wire_topic[26..30].copy_from_slice(&(MAX_TOPIC_LEN as u32).to_be_bytes());
        oversized_wire_topic[30] = 0;
        assert!(matches!(
            RawHeader::decode(&oversized_wire_topic),
            Err(Error::TopicTooLong(256))
        ));
    }

    #[test]
    fn byte_by_byte_with_and_without_timestamps() {
        let mut dec = FrameDecoder::new();
        for roundtrip in [None, Some([1, 20, 300, 4000, u64::MAX])] {
            let mut header = RawHeader::from(&Header::new(3, Flags::RESPONSE, "", "reply"));
            header.topic = Bytes::from_static(&[0xff]);
            header.control_data = 42;
            header.roundtrip = roundtrip;
            let frame = RawFrame::new(header, b"payload".as_slice());
            let bytes = frame.encode().unwrap();
            let (text, _) = Header::decode(&bytes).unwrap();
            assert_eq!(text.topic.len(), 3);
            assert_eq!(text.roundtrip, roundtrip);

            for (i, byte) in bytes.iter().enumerate() {
                dec.push(std::slice::from_ref(byte));
                let next = dec.next_raw_frame().unwrap();
                if i + 1 == bytes.len() {
                    let next = next.unwrap();
                    assert_eq!(next, frame);
                    assert_eq!(next.encode().unwrap(), bytes);
                } else {
                    assert!(next.is_none());
                }
            }
            assert_eq!(dec.buffered(), 0);
        }
    }

    #[test]
    fn raw_decoder_checks_the_payload_limit_before_payload_arrives() {
        let mut bytes = Vec::new();
        RawHeader::from(&Header::new(3, Flags::NONE, "topic", ""))
            .encode_into(7, &mut bytes)
            .unwrap();
        let mut dec = FrameDecoder::with_limits(&Limits::default().with_max_payload(3));
        dec.push(&bytes);
        assert!(matches!(
            dec.next_raw_frame(),
            Err(Error::PayloadTooLarge { len: 7, max: 3 })
        ));
        assert_eq!(dec.buffered(), bytes.len());
    }

    fn compare_decoders(wire: &[u8]) {
        match (Header::decode(wire), RawHeader::decode(wire)) {
            (Ok((text, text_len)), Ok((raw, raw_len))) => {
                assert_eq!(text_len, raw_len);
                assert_eq!(raw.seq, text.seq);
                assert_eq!(raw.flags, text.flags);
                assert_eq!(raw.control_data, text.control_data);
                assert_eq!(raw.roundtrip, text.roundtrip);
                if !text.topic.contains('\0') && !text.reply_topic.contains('\0') {
                    assert_eq!(String::from_utf8_lossy(&raw.topic), text.topic);
                    assert_eq!(String::from_utf8_lossy(&raw.reply_topic), text.reply_topic);
                }
            }
            (Err(text), Err(raw)) => assert_eq!(discriminant(&text), discriminant(&raw)),
            (text, raw) => panic!("decoders disagree: {text:?}, {raw:?}"),
        }
    }

    #[test]
    fn decoders_agree_on_mutations_and_truncations() {
        let mut header = Header::new(
            3,
            Flags::REQUEST | Flags::RAW_BINARY,
            "Device.X",
            "rbus.t.INBOX.1",
        );
        for roundtrip in [None, Some([1, 2, 3, 4, 5])] {
            header.roundtrip = roundtrip;
            let mut good = Vec::new();
            header.encode_into(7, &mut good).unwrap();
            for len in 0..=good.len() {
                compare_decoders(&good[..len]);
            }
            let mut bad = good.clone();
            for (i, &original) in good.iter().enumerate() {
                for byte in 0..=u8::MAX {
                    bad[i] = byte;
                    compare_decoders(&bad);
                }
                bad[i] = original;
            }
            // Move the terminating marker to produce an invalid fixed size.
            let at = good.len() - 2;
            bad.insert(at, 0);
            bad[5] += 1;
            compare_decoders(&bad);
        }
    }

    proptest! {
        #[test]
        fn non_nul_topics_round_trip(
            topic in prop::collection::vec(1..=u8::MAX, 0..MAX_TOPIC_LEN),
            reply_topic in prop::collection::vec(1..=u8::MAX, 0..MAX_TOPIC_LEN),
            roundtrip in prop::option::of(any::<[u64; 5]>()),
            seq: u32,
            control_data: u32,
            flags: u32,
            payload_len: u16,
        ) {
            let header = RawHeader {
                seq,
                flags: Flags(flags),
                control_data,
                topic: topic.into(),
                reply_topic: reply_topic.into(),
                roundtrip,
            };
            let mut bytes = Vec::new();
            let payload_len = usize::from(payload_len);
            header.encode_into(payload_len, &mut bytes).unwrap();
            prop_assert_eq!(bytes.len(), header.encoded_len());
            prop_assert_eq!(RawHeader::decode(&bytes).unwrap(), (header, payload_len));
            compare_decoders(&bytes);
        }
    }
}
