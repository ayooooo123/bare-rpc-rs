//! Wire-compatible Rust implementation of Holepunch's `bare-rpc` (`librpc` ABI),
//! supporting unary requests, fire-and-forget events, streaming replies with
//! `PAUSE`/`RESUME` backpressure, and `CANCEL = 4` request cancellation.

#![forbid(unsafe_code)]

pub mod error;
pub mod session;
pub mod stream;
pub mod wire;

pub use bytes::Bytes;
pub use error::{RemoteError, Result, RpcError};
pub use session::{
    BoxFuture, CancelSignal, CommandRouter, Handler, IncomingEvent, IncomingRequest, Options, Rpc,
};
pub use stream::{IncomingStream, OutgoingStream};
pub use wire::{
    DEFAULT_MAX_BUFFERED_BYTES, DEFAULT_MAX_FRAME_SIZE, FrameSplitter, HIGH_WATER_MARK,
    MAX_PENDING_RESPONSES, Message, STREAM_CLOSE, STREAM_DATA, STREAM_DESTROY, STREAM_END,
    STREAM_ERROR, STREAM_OPEN, STREAM_PAUSE, STREAM_REQUEST, STREAM_RESPONSE, STREAM_RESUME,
    TYPE_CANCEL, TYPE_REQUEST, TYPE_RESPONSE, TYPE_STREAM, decode_frame, encode_frame,
};
