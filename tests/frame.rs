use chronos_mq::frame::{
    encode_frame, encode_frame_with_limits, read_frame, FrameError, FrameLimits, RawMessage,
};
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::AsyncRead;

struct ChunkedReader {
    data: Vec<u8>,
    pos: usize,
    chunk: usize,
}

impl AsyncRead for ChunkedReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pos >= self.data.len() {
            return Poll::Ready(Ok(()));
        }
        let n = self
            .chunk
            .min(buf.remaining())
            .min(self.data.len() - self.pos);
        let start = self.pos;
        buf.put_slice(&self.data[start..start + n]);
        self.pos += n;
        Poll::Ready(Ok(()))
    }
}

fn raw_header(frame_len: u32, key_len: u32, value_len: u32) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&frame_len.to_be_bytes());
    out.extend_from_slice(&key_len.to_be_bytes());
    out.extend_from_slice(&value_len.to_be_bytes());
    out
}

#[tokio::test]
async fn valid_frame_decodes() {
    let encoded = encode_frame(b"key", b"value").unwrap();
    let expected_frame_len = u32::from_be_bytes(encoded[..4].try_into().unwrap());
    assert_eq!(expected_frame_len, 16);
    let mut reader: &[u8] = &encoded;
    let message = read_frame(&mut reader, &FrameLimits::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        message,
        RawMessage {
            key: b"key".to_vec(),
            value: b"value".to_vec()
        }
    );
    assert!(read_frame(&mut reader, &FrameLimits::default())
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn empty_value_decodes() {
    let encoded = encode_frame(b"k", b"").unwrap();
    let mut reader: &[u8] = &encoded;
    let message = read_frame(&mut reader, &FrameLimits::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.value, Vec::<u8>::new());
}

#[tokio::test]
async fn multiple_concatenated_frames_decode() {
    let mut data = encode_frame(b"a", b"1").unwrap();
    data.extend_from_slice(&encode_frame(b"b", b"22").unwrap());
    data.extend_from_slice(&encode_frame(b"c", b"333").unwrap());
    let mut reader: &[u8] = &data;
    let limits = FrameLimits::default();
    assert_eq!(
        read_frame(&mut reader, &limits).await.unwrap().unwrap().key,
        b"a"
    );
    assert_eq!(
        read_frame(&mut reader, &limits)
            .await
            .unwrap()
            .unwrap()
            .value,
        b"22"
    );
    assert_eq!(
        read_frame(&mut reader, &limits).await.unwrap().unwrap().key,
        b"c"
    );
    assert!(read_frame(&mut reader, &limits).await.unwrap().is_none());
}

#[tokio::test]
async fn fragmented_delivery_one_byte_at_a_time() {
    let encoded = encode_frame(b"fragmented-key", b"fragmented-value").unwrap();
    let mut reader = ChunkedReader {
        data: encoded,
        pos: 0,
        chunk: 1,
    };
    let message = read_frame(&mut reader, &FrameLimits::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.key, b"fragmented-key");
    assert_eq!(message.value, b"fragmented-value");
}

#[tokio::test]
async fn clean_eof_is_none() {
    let mut reader: &[u8] = &[];
    assert!(read_frame(&mut reader, &FrameLimits::default())
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn truncated_frame_length_header() {
    let mut reader: &[u8] = &[0, 0];
    let err = read_frame(&mut reader, &FrameLimits::default())
        .await
        .unwrap_err();
    assert!(matches!(err, FrameError::TruncatedHeader));
}

#[tokio::test]
async fn truncated_key_value_length_header() {
    let mut data = Vec::new();
    data.extend_from_slice(&16u32.to_be_bytes());
    data.extend_from_slice(&[0, 0, 0]);
    let mut reader: &[u8] = &data;
    let err = read_frame(&mut reader, &FrameLimits::default())
        .await
        .unwrap_err();
    assert!(matches!(err, FrameError::TruncatedHeader));
}

#[tokio::test]
async fn truncated_body() {
    let mut data = raw_header(8 + 3 + 5, 3, 5);
    data.extend_from_slice(b"ke");
    let mut reader: &[u8] = &data;
    let err = read_frame(&mut reader, &FrameLimits::default())
        .await
        .unwrap_err();
    assert!(matches!(err, FrameError::TruncatedBody));
}

#[tokio::test]
async fn undersized_frame_length_rejected() {
    for frame_len in [0u32, 1, 7] {
        let mut reader: &[u8] = &frame_len.to_be_bytes();
        let err = read_frame(&mut reader, &FrameLimits::default())
            .await
            .unwrap_err();
        assert!(
            matches!(err, FrameError::InvalidFrameLength { .. }),
            "frame_len {frame_len}"
        );
    }
}

#[tokio::test]
async fn oversized_frame_rejected_before_body_read() {
    let limits = FrameLimits::new(64, 16).unwrap();
    let mut data = (65u32).to_be_bytes().to_vec();
    data.extend_from_slice(b"garbage-that-should-not-be-allocated-or-read");
    let mut reader: &[u8] = &data;
    let err = read_frame(&mut reader, &limits).await.unwrap_err();
    assert!(matches!(
        err,
        FrameError::FrameTooLarge {
            frame_len: 65,
            max: 64
        }
    ));
}

#[tokio::test]
async fn oversized_key_rejected() {
    let limits = FrameLimits::new(4096, 4).unwrap();
    let mut data = raw_header(8 + 5 + 1, 5, 1);
    data.extend_from_slice(b"key12v");
    let mut reader: &[u8] = &data;
    let err = read_frame(&mut reader, &limits).await.unwrap_err();
    assert!(matches!(
        err,
        FrameError::KeyTooLarge { key_len: 5, max: 4 }
    ));
}

#[tokio::test]
async fn empty_key_rejected_on_decode_and_encode() {
    let mut data = raw_header(9, 0, 1);
    data.push(b'v');
    let mut reader: &[u8] = &data;
    let err = read_frame(&mut reader, &FrameLimits::default())
        .await
        .unwrap_err();
    assert!(matches!(err, FrameError::EmptyKey));
    assert!(matches!(
        encode_frame(b"", b"v").unwrap_err(),
        FrameError::EmptyKey
    ));
}

#[tokio::test]
async fn inconsistent_lengths_rejected() {
    let mut data = raw_header(8 + 2 + 2, 2, 99);
    data.extend_from_slice(b"abcd");
    let mut reader: &[u8] = &data;
    let err = read_frame(&mut reader, &FrameLimits::default())
        .await
        .unwrap_err();
    assert!(matches!(err, FrameError::InconsistentLengths { .. }));
}

#[tokio::test]
async fn overflowing_lengths_rejected() {
    let limits = FrameLimits::new(u32::MAX as usize, 1024).unwrap();
    let mut data = raw_header(u32::MAX, 1, u32::MAX);
    data.extend_from_slice(b"ab");
    let mut reader: &[u8] = &data;
    let err = read_frame(&mut reader, &limits).await.unwrap_err();
    assert!(matches!(err, FrameError::InconsistentLengths { .. }));
}

#[tokio::test]
async fn encode_oversized_rejected() {
    let limits = FrameLimits::new(16, 8).unwrap();
    let err = encode_frame_with_limits(b"key", b"value-too-long", &limits).unwrap_err();
    assert!(matches!(err, FrameError::FrameTooLarge { .. }));
    let key_err = encode_frame_with_limits(b"123456789", b"v", &limits).unwrap_err();
    assert!(matches!(key_err, FrameError::KeyTooLarge { .. }));
}

#[test]
fn invalid_limits_rejected() {
    assert!(FrameLimits::new(8, 1).is_err());
    assert!(FrameLimits::new(64, 0).is_err());
    assert!(FrameLimits::new(64, 57).is_err());
    assert!(FrameLimits::new(64, 56).is_ok());
    assert!(FrameLimits::new(u32::MAX as usize + 1, 1).is_err());
}
