use std::fmt;

/// Wire error carried in `RESPONSE` (`hasError = true`), `STREAM` (`ERROR`),
/// and `CANCEL` frames: `(message: utf8, code: utf8, errno: int)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteError {
    pub message: String,
    pub code: String,
    pub errno: i64,
}

impl RemoteError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: String::new(),
            errno: 0,
        }
    }

    pub fn with_code(message: impl Into<String>, code: impl Into<String>, errno: i64) -> Self {
        Self {
            message: message.into(),
            code: code.into(),
            errno,
        }
    }

    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::with_code(message, "CANCELLED", 0)
    }

    pub(crate) fn message_too_large(size: usize) -> Self {
        Self::with_code(
            format!("Message too large: {size} bytes"),
            "MESSAGE_TOO_LARGE",
            0,
        )
    }

    pub fn unknown_command(command: u64) -> Self {
        Self::with_code(format!("Unknown command '{command}'"), "UNKNOWN_COMMAND", 0)
    }
}

impl fmt::Display for RemoteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.code.is_empty() {
            write!(f, "{}", self.message)
        } else {
            write!(f, "[{}] {}", self.code, self.message)
        }
    }
}

impl std::error::Error for RemoteError {}

/// Protocol, framing, flow-control, and session errors.
#[derive(Debug)]
pub enum RpcError {
    FrameTooLarge { size: usize, limit: usize },
    UnknownMessage(u64),
    MalformedFrame(String),
    StreamOverflow { buffered: usize, limit: usize },
    TooManyPending { limit: usize },
    Remote(RemoteError),
    Cancelled(RemoteError),
    UnexpectedStream,
    AlreadySent,
    AlreadyReceived,
    Closed,
    Io(std::io::Error),
}

impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FrameTooLarge { size, limit } => {
                write!(f, "frame of {size} bytes exceeds limit of {limit} bytes")
            }
            Self::UnknownMessage(t) => write!(f, "unknown bare-rpc message type '{t}'"),
            Self::MalformedFrame(msg) => write!(f, "malformed bare-rpc frame: {msg}"),
            Self::StreamOverflow { buffered, limit } => {
                write!(
                    f,
                    "stream buffered {buffered} bytes exceeding limit of {limit}"
                )
            }
            Self::TooManyPending { limit } => {
                write!(f, "too many pending responses (limit {limit})")
            }
            Self::Remote(err) => write!(f, "remote error: {err}"),
            Self::Cancelled(err) => write!(f, "request cancelled: {err}"),
            Self::UnexpectedStream => write!(
                f,
                "peer replied with a stream where unary data was expected"
            ),
            Self::AlreadySent => write!(f, "request or response already sent"),
            Self::AlreadyReceived => write!(f, "response or stream already consumed"),
            Self::Closed => write!(f, "bare-rpc session closed"),
            Self::Io(err) => write!(f, "transport I/O error: {err}"),
        }
    }
}

impl std::error::Error for RpcError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Remote(e) | Self::Cancelled(e) => Some(e),
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for RpcError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<compact_encoding::Error> for RpcError {
    fn from(err: compact_encoding::Error) -> Self {
        Self::MalformedFrame(err.to_string())
    }
}

pub type Result<T, E = RpcError> = std::result::Result<T, E>;
