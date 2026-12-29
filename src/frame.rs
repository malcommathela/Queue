use std::fmt;
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt};

pub const MAX_FRAME_SIZE: usize = 1 << 20;
pub const MAX_KEY_SIZE: usize = 1024;
pub const FRAME_LEN_BYTES: usize = 4;
pub const KEY_LEN_BYTES: usize = 4;
pub const VALUE_LEN_BYTES: usize = 4;
pub const HEADER_AFTER_FRAME_LEN: usize = KEY_LEN_BYTES + VALUE_LEN_BYTES;
pub const MIN_FRAME_SIZE: usize = HEADER_AFTER_FRAME_LEN + 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FrameLimits {
    pub max_frame_size: usize,
    pub max_key_size: usize,
}

impl Default for FrameLimits {
    fn default() -> Self {
        Self {
            max_frame_size: MAX_FRAME_SIZE,
            max_key_size: MAX_KEY_SIZE,
        }
    }
}

impl FrameLimits {
    pub fn new(max_frame_size: usize, max_key_size: usize) -> Result<Self, FrameError> {
        if max_frame_size < MIN_FRAME_SIZE {
            return Err(FrameError::InvalidLimits {
                max_frame_size,
                max_key_size,
            });
        }
        if max_frame_size > u32::MAX as usize {
            return Err(FrameError::InvalidLimits {
                max_frame_size,
                max_key_size,
            });
        }
        if max_key_size == 0 || max_key_size > max_frame_size - HEADER_AFTER_FRAME_LEN {
            return Err(FrameError::InvalidLimits {
                max_frame_size,
                max_key_size,
            });
        }
        Ok(Self {
            max_frame_size,
            max_key_size,
        })
    }
}

#[derive(Debug)]
pub enum FrameError {
    Io(io::Error),
    ReceiverClosed,
    TruncatedHeader,
    TruncatedBody,
    EmptyKey,
    FrameTooLarge {
        frame_len: usize,
        max: usize,
    },
    KeyTooLarge {
        key_len: usize,
        max: usize,
    },
    InvalidFrameLength {
        frame_len: usize,
    },
    InconsistentLengths {
        frame_len: usize,
        key_len: usize,
        value_len: usize,
    },
    InvalidLimits {
        max_frame_size: usize,
        max_key_size: usize,
    },
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "io error: {e}"),
            Self::ReceiverClosed => write!(f, "ingress receiver closed"),
            Self::TruncatedHeader => write!(f, "truncated frame header"),
            Self::TruncatedBody => write!(f, "truncated frame body"),
            Self::EmptyKey => write!(f, "empty key"),
            Self::FrameTooLarge { frame_len, max } => {
                write!(f, "frame length {frame_len} exceeds maximum {max}")
            }
            Self::KeyTooLarge { key_len, max } => {
                write!(f, "key length {key_len} exceeds maximum {max}")
            }
            Self::InvalidFrameLength { frame_len } => {
                write!(f, "invalid frame length {frame_len}")
            }
            Self::InconsistentLengths { frame_len, key_len, value_len } => write!(
                f,
                "frame length {frame_len} inconsistent with key length {key_len} and value length {value_len}"
            ),
            Self::InvalidLimits { max_frame_size, max_key_size } => write!(
                f,
                "invalid frame limits max_frame_size={max_frame_size} max_key_size={max_key_size}"
            ),
        }
    }
}

impl std::error::Error for FrameError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for FrameError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RawMessage {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

pub fn encode_frame(key: &[u8], value: &[u8]) -> Result<Vec<u8>, FrameError> {
    encode_frame_with_limits(key, value, &FrameLimits::default())
}

pub fn encode_frame_with_limits(
    key: &[u8],
    value: &[u8],
    limits: &FrameLimits,
) -> Result<Vec<u8>, FrameError> {
    if key.is_empty() {
        return Err(FrameError::EmptyKey);
    }
    if key.len() > limits.max_key_size {
        return Err(FrameError::KeyTooLarge {
            key_len: key.len(),
            max: limits.max_key_size,
        });
    }
    let payload_len = key
        .len()
        .checked_add(value.len())
        .ok_or(FrameError::InvalidFrameLength {
            frame_len: usize::MAX,
        })?;
    let frame_len =
        HEADER_AFTER_FRAME_LEN
            .checked_add(payload_len)
            .ok_or(FrameError::InvalidFrameLength {
                frame_len: usize::MAX,
            })?;
    if frame_len > limits.max_frame_size {
        return Err(FrameError::FrameTooLarge {
            frame_len,
            max: limits.max_frame_size,
        });
    }
    if frame_len > u32::MAX as usize {
        return Err(FrameError::InvalidFrameLength { frame_len });
    }
    let mut out = Vec::with_capacity(FRAME_LEN_BYTES + frame_len);
    out.extend_from_slice(&(frame_len as u32).to_be_bytes());
    out.extend_from_slice(&(key.len() as u32).to_be_bytes());
    out.extend_from_slice(&(value.len() as u32).to_be_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(value);
    Ok(out)
}

async fn fill<R: AsyncRead + Unpin>(reader: &mut R, buf: &mut [u8]) -> Result<usize, FrameError> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]).await {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(FrameError::Io(e)),
        }
    }
    Ok(filled)
}

pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    limits: &FrameLimits,
) -> Result<Option<RawMessage>, FrameError> {
    let mut len_buf = [0u8; FRAME_LEN_BYTES];
    let n = fill(reader, &mut len_buf).await?;
    if n == 0 {
        return Ok(None);
    }
    if n < FRAME_LEN_BYTES {
        return Err(FrameError::TruncatedHeader);
    }
    let frame_len = u32::from_be_bytes(len_buf) as usize;
    if frame_len < HEADER_AFTER_FRAME_LEN {
        return Err(FrameError::InvalidFrameLength { frame_len });
    }
    if frame_len > limits.max_frame_size {
        return Err(FrameError::FrameTooLarge {
            frame_len,
            max: limits.max_frame_size,
        });
    }
    let mut lens_buf = [0u8; HEADER_AFTER_FRAME_LEN];
    let n = fill(reader, &mut lens_buf).await?;
    if n < HEADER_AFTER_FRAME_LEN {
        return Err(FrameError::TruncatedHeader);
    }
    let key_len = u32::from_be_bytes(lens_buf[..KEY_LEN_BYTES].try_into().unwrap()) as usize;
    let value_len = u32::from_be_bytes(lens_buf[KEY_LEN_BYTES..].try_into().unwrap()) as usize;
    if key_len == 0 {
        return Err(FrameError::EmptyKey);
    }
    if key_len > limits.max_key_size {
        return Err(FrameError::KeyTooLarge {
            key_len,
            max: limits.max_key_size,
        });
    }
    let expected = key_len
        .checked_add(value_len)
        .and_then(|p| HEADER_AFTER_FRAME_LEN.checked_add(p));
    match expected {
        Some(e) if e == frame_len => {}
        _ => {
            return Err(FrameError::InconsistentLengths {
                frame_len,
                key_len,
                value_len,
            })
        }
    }
    let body_len = frame_len - HEADER_AFTER_FRAME_LEN;
    let mut body = vec![0u8; body_len];
    let n = fill(reader, &mut body).await?;
    if n < body_len {
        return Err(FrameError::TruncatedBody);
    }
    let value = body.split_off(key_len);
    Ok(Some(RawMessage { key: body, value }))
}
