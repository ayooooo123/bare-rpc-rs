use bytes::{Buf, Bytes, BytesMut};
use compact_encoding::{Reader, Writer};

use crate::error::{RemoteError, Result, RpcError};

pub const TYPE_REQUEST: u64 = 1;
pub const TYPE_RESPONSE: u64 = 2;
pub const TYPE_STREAM: u64 = 3;
pub const TYPE_CANCEL: u64 = 4;

pub const STREAM_OPEN: u64 = 0x1;
pub const STREAM_CLOSE: u64 = 0x2;
pub const STREAM_PAUSE: u64 = 0x4;
pub const STREAM_RESUME: u64 = 0x8;
pub const STREAM_DATA: u64 = 0x10;
pub const STREAM_END: u64 = 0x20;
pub const STREAM_DESTROY: u64 = 0x40;
pub const STREAM_ERROR: u64 = 0x80;
pub const STREAM_REQUEST: u64 = 0x100;
pub const STREAM_RESPONSE: u64 = 0x200;

/// Valid low-byte action mask + direction bits.
pub const STREAM_KNOWN_BITS: u64 = STREAM_OPEN
    | STREAM_CLOSE
    | STREAM_PAUSE
    | STREAM_RESUME
    | STREAM_DATA
    | STREAM_END
    | STREAM_DESTROY
    | STREAM_ERROR
    | STREAM_REQUEST
    | STREAM_RESPONSE;

/// Default maximum frame size (16 MiB, matching `bare-rpc` JS, Swift, and Kotlin).
pub const DEFAULT_MAX_FRAME_SIZE: usize = 16 * 1024 * 1024;
/// Default maximum unread buffered bytes per incoming stream (16 MiB).
pub const DEFAULT_MAX_BUFFERED_BYTES: usize = 16 * 1024 * 1024;
/// High-water mark at which incoming streams emit `STREAM | PAUSE` (16 KiB, matching `bare-rpc-kotlin`).
pub const HIGH_WATER_MARK: usize = 16 * 1024;
/// Maximum simultaneous pending outbound requests (matching `bare-rpc` JS).
pub const MAX_PENDING_RESPONSES: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    Request {
        id: u64,
        command: u64,
        stream: u64,
        data: Option<Bytes>,
    },
    Response {
        id: u64,
        stream: u64,
        error: Option<RemoteError>,
        data: Option<Bytes>,
    },
    Stream {
        id: u64,
        flags: u64,
        error: Option<RemoteError>,
        data: Option<Bytes>,
    },
    Cancel {
        id: u64,
        error: RemoteError,
    },
}

impl Message {
    pub fn id(&self) -> u64 {
        match self {
            Self::Request { id, .. }
            | Self::Response { id, .. }
            | Self::Stream { id, .. }
            | Self::Cancel { id, .. } => *id,
        }
    }
}

fn encode_error(w: &mut Writer, err: &RemoteError) {
    w.string(&err.message);
    w.string(&err.code);
    w.int(err.errno);
}

fn decode_error(r: &mut Reader) -> Result<RemoteError> {
    let message = r.string()?;
    let code = r.string()?;
    let errno = r.int()?;
    Ok(RemoteError {
        message,
        code,
        errno,
    })
}

/// Encodes one `bare-rpc` message with its 4-byte little-endian body-length prefix.
pub fn encode_frame(msg: &Message) -> Bytes {
    let mut body = Writer::new();
    match msg {
        Message::Request {
            id,
            command,
            stream,
            data,
        } => {
            body.uint(TYPE_REQUEST);
            body.uint(*id);
            body.uint(*command);
            body.uint(*stream);
            if *stream == 0 {
                body.buffer(data.as_deref().unwrap_or(&[]));
            }
        }
        Message::Response {
            id,
            stream,
            error,
            data,
        } => {
            body.uint(TYPE_RESPONSE);
            body.uint(*id);
            body.bool(error.is_some());
            body.uint(*stream);
            if let Some(err) = error {
                encode_error(&mut body, err);
            } else if *stream == 0 {
                body.buffer(data.as_deref().unwrap_or(&[]));
            }
        }
        Message::Stream {
            id,
            flags,
            error,
            data,
        } => {
            body.uint(TYPE_STREAM);
            body.uint(*id);
            body.uint(*flags);
            if (flags & STREAM_ERROR) != 0 {
                let default_err = RemoteError::new("");
                encode_error(&mut body, error.as_ref().unwrap_or(&default_err));
            } else if (flags & STREAM_DATA) != 0 {
                body.buffer(data.as_deref().unwrap_or(&[]));
            }
        }
        Message::Cancel { id, error } => {
            body.uint(TYPE_CANCEL);
            body.uint(*id);
            encode_error(&mut body, error);
        }
    }

    let body_bytes = body.finish();
    let body_len = u32::try_from(body_bytes.len()).expect("bare-rpc frame exceeds u32::MAX");
    let mut out = BytesMut::with_capacity(4 + body_bytes.len());
    out.extend_from_slice(&body_len.to_le_bytes());
    out.extend_from_slice(&body_bytes);
    out.freeze()
}

/// Decodes one frame from the front of `buf` (including its 4-byte length prefix).
/// Returns `(message, total_bytes_consumed)`.
///
/// Follows `bare-rpc-test/WIRE.md`:
/// - Rejects frames whose `4 + body_len > max_frame_size`.
/// - Rejects truncated frames (`buf.len() < 4 + body_len`).
/// - Ignores leftover trailing bytes inside the declared frame length.
/// - Rejects unknown message types outside 1..=4 with `RpcError::UnknownMessage`.
pub fn decode_frame(buf: Bytes, max_frame_size: usize) -> Result<(Message, usize)> {
    if buf.len() < 4 {
        return Err(RpcError::MalformedFrame(
            "truncated frame length prefix".into(),
        ));
    }
    let body_len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    let total = 4usize
        .checked_add(body_len)
        .ok_or_else(|| RpcError::MalformedFrame("frame length overflow".into()))?;
    if total > max_frame_size {
        return Err(RpcError::FrameTooLarge {
            size: total,
            limit: max_frame_size,
        });
    }
    if buf.len() < total {
        return Err(RpcError::MalformedFrame(format!(
            "truncated frame: promised {body_len} body bytes, got {}",
            buf.len() - 4
        )));
    }
    let body = buf.slice(4..total);
    let msg = decode_body(body)?;
    Ok((msg, total))
}

fn decode_body(body: Bytes) -> Result<Message> {
    let mut r = Reader::new(body);
    let msg_type = r.uint()?;
    let id = r.uint()?;

    match msg_type {
        TYPE_REQUEST => {
            let command = r.uint()?;
            let stream = r.uint()?;
            let data = if stream == 0 { Some(r.buffer()?) } else { None };
            Ok(Message::Request {
                id,
                command,
                stream,
                data,
            })
        }
        TYPE_RESPONSE => {
            let has_error = r.bool()?;
            let stream = r.uint()?;
            if has_error {
                let error = Some(decode_error(&mut r)?);
                Ok(Message::Response {
                    id,
                    stream,
                    error,
                    data: None,
                })
            } else if stream == 0 {
                let data = Some(r.buffer()?);
                Ok(Message::Response {
                    id,
                    stream,
                    error: None,
                    data,
                })
            } else {
                Ok(Message::Response {
                    id,
                    stream,
                    error: None,
                    data: None,
                })
            }
        }
        TYPE_STREAM => {
            let flags = r.uint()?;
            if (flags & STREAM_ERROR) != 0 {
                let error = Some(decode_error(&mut r)?);
                Ok(Message::Stream {
                    id,
                    flags,
                    error,
                    data: None,
                })
            } else if (flags & STREAM_DATA) != 0 {
                let data = Some(r.buffer()?);
                Ok(Message::Stream {
                    id,
                    flags,
                    error: None,
                    data,
                })
            } else {
                Ok(Message::Stream {
                    id,
                    flags,
                    error: None,
                    data: None,
                })
            }
        }
        TYPE_CANCEL => {
            let error = decode_error(&mut r)?;
            Ok(Message::Cancel { id, error })
        }
        other => Err(RpcError::UnknownMessage(other)),
    }
}

/// Bytes that hold the type and id of a message: at most nine each, as a peer may write them wide.
const HEAD_LEN: usize = 18;
/// A length over this many times the limit is taken for garbage, not for a message to drop
/// (256 MiB at the default limit).
const MAX_DROPPED_FACTOR: usize = 16;

/// One step of [`FrameSplitter::next_frame`].
#[derive(Debug)]
pub(crate) enum Frame {
    Message(Message),
    /// A request or response over the limit. The splitter drops its bytes as they come.
    Oversized {
        request: bool,
        id: u64,
        size: usize,
    },
}

/// Amortized streaming frame splitter enforcing `max_frame_size` as soon as the
/// 4-byte length prefix arrives.
pub struct FrameSplitter {
    buf: BytesMut,
    max_frame_size: usize,
    /// Bytes of an oversized frame that are still to come.
    dropping: usize,
}

impl FrameSplitter {
    pub fn new(max_frame_size: usize) -> Self {
        assert!(max_frame_size > 0, "max_frame_size must be positive");
        Self {
            buf: BytesMut::with_capacity(64 * 1024),
            max_frame_size,
            dropping: 0,
        }
    }

    /// Feeds incoming bytes and yields all complete decoded frames in order.
    /// Any frame over the limit is an error here; a session refuses single messages instead.
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<Message>> {
        self.feed(chunk);
        let mut out = Vec::new();
        while let Some(frame) = self.next_frame()? {
            match frame {
                Frame::Message(msg) => out.push(msg),
                Frame::Oversized { size, .. } => return Err(self.too_large(size)),
            }
        }
        Ok(out)
    }

    /// Takes in bytes for [`Self::next_frame`], without those of an oversized frame.
    pub(crate) fn feed(&mut self, chunk: &[u8]) {
        let dropped = self.dropping.min(chunk.len());
        self.dropping -= dropped;
        self.buf.extend_from_slice(&chunk[dropped..]);
    }

    /// Decodes the next frame, so that a caller handles each message before a later one can fail.
    /// `None`: more bytes are needed. After an error the stream cannot be read further.
    pub(crate) fn next_frame(&mut self) -> Result<Option<Frame>> {
        if self.buf.len() < 4 {
            return Ok(None);
        }
        let body_len =
            u32::from_le_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]]) as usize;
        let total = 4usize
            .checked_add(body_len)
            .ok_or_else(|| RpcError::MalformedFrame("frame length overflow".into()))?;
        if total > self.max_frame_size {
            return self.refuse(total);
        }
        if self.buf.len() < total {
            return Ok(None);
        }
        let frame = self.buf.split_to(total).freeze();
        decode_body(frame.slice(4..)).map(|msg| Some(Frame::Message(msg)))
    }

    /// Only a request or a response can be refused alone: without a stream piece, its reader would
    /// see a hole, and a lost cancel would leave work running.
    fn refuse(&mut self, total: usize) -> Result<Option<Frame>> {
        if total > self.max_frame_size.saturating_mul(MAX_DROPPED_FACTOR) {
            return Err(self.too_large(total));
        }
        let head = total.min(4 + HEAD_LEN);
        if self.buf.len() < head {
            return Ok(None);
        }
        let mut r = Reader::new(Bytes::copy_from_slice(&self.buf[4..head]));
        let request = match r.uint()? {
            TYPE_REQUEST => true,
            TYPE_RESPONSE => false,
            _ => return Err(self.too_large(total)),
        };
        let id = r.uint()?;
        let here = total.min(self.buf.len());
        if self.buf.len() - here <= here {
            // Frees a buffer that may have grown to the size of this frame. Copies no more bytes
            // than it drops, so many such frames in one chunk stay cheap.
            self.buf = BytesMut::from(&self.buf[here..]);
        } else {
            self.buf.advance(here);
        }
        self.dropping = total - here;
        Ok(Some(Frame::Oversized {
            request,
            id,
            size: total,
        }))
    }

    fn too_large(&self, size: usize) -> RpcError {
        RpcError::FrameTooLarge {
            size,
            limit: self.max_frame_size,
        }
    }

    /// True if partial unread bytes remain when the transport closes.
    pub fn has_partial(&self) -> bool {
        !self.buf.is_empty() || self.dropping > 0
    }

    pub fn remaining(&self) -> usize {
        self.buf.remaining()
    }
}
