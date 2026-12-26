use std::collections::HashMap;
use std::future::Future;
use std::io::{Read, Write};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Mutex, Notify, mpsc, oneshot};

use crate::error::{RemoteError, Result, RpcError};
use crate::stream::{IncomingStream, IncomingStreamInner, OutgoingStream, OutgoingStreamInner};
use crate::wire::{
    DEFAULT_MAX_BUFFERED_BYTES, DEFAULT_MAX_FRAME_SIZE, FrameSplitter, MAX_PENDING_RESPONSES,
    Message, STREAM_CLOSE, STREAM_DATA, STREAM_DESTROY, STREAM_END, STREAM_ERROR, STREAM_OPEN,
    STREAM_PAUSE, STREAM_REQUEST, STREAM_RESPONSE, STREAM_RESUME, encode_frame,
};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Configuration for a [`Session`] / [`Rpc`] instance.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub max_frame_size: usize,
    pub max_buffered_bytes: usize,
    pub max_pending_responses: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            max_buffered_bytes: DEFAULT_MAX_BUFFERED_BYTES,
            max_pending_responses: MAX_PENDING_RESPONSES,
        }
    }
}

/// Signal resolved when the remote peer sends `CANCEL = 4` for an in-flight request.
#[derive(Clone)]
pub struct CancelSignal {
    cancelled: Arc<AtomicBool>,
    reason: Arc<Mutex<Option<RemoteError>>>,
    notify: Arc<Notify>,
}

impl CancelSignal {
    fn new() -> Self {
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
            reason: Arc::new(Mutex::new(None)),
            notify: Arc::new(Notify::new()),
        }
    }

    async fn trigger(&self, err: RemoteError) {
        *self.reason.lock().await = Some(err);
        self.cancelled.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    pub async fn cancelled(&self) -> RemoteError {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.cancelled.load(Ordering::SeqCst) {
                return self
                    .reason
                    .lock()
                    .await
                    .clone()
                    .unwrap_or_else(|| RemoteError::cancelled("request cancelled"));
            }
            notified.await;
        }
    }
}

/// An incoming fire-and-forget event (`id == 0`).
#[derive(Clone, Debug)]
pub struct IncomingEvent {
    pub command: u64,
    pub data: Bytes,
}

/// An incoming peer request (`id > 0`). Answer once via [`reply`], [`reject`],
/// or [`create_response_stream`].
pub struct IncomingRequest {
    id: u64,
    command: u64,
    data: Option<Bytes>,
    request_stream: Option<IncomingStream>,
    cancel: CancelSignal,
    outbound: mpsc::UnboundedSender<Message>,
    outgoing_streams: Arc<Mutex<HashMap<u64, Arc<OutgoingStreamInner>>>>,
    answered: bool,
}

impl IncomingRequest {
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn command(&self) -> u64 {
        self.command
    }

    pub fn data(&self) -> &[u8] {
        self.data.as_deref().unwrap_or(&[])
    }

    pub fn into_data(&mut self) -> Bytes {
        self.data.take().unwrap_or_default()
    }

    pub fn take_request_stream(&mut self) -> Option<IncomingStream> {
        self.request_stream.take()
    }

    pub fn cancel_signal(&self) -> CancelSignal {
        self.cancel.clone()
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Sends a unary reply payload.
    pub fn reply(mut self, data: Bytes) -> Result<()> {
        if self.answered {
            return Err(RpcError::AlreadySent);
        }
        self.answered = true;
        self.outbound
            .send(Message::Response {
                id: self.id,
                stream: 0,
                error: None,
                data: Some(data),
            })
            .map_err(|_| RpcError::Closed)
    }

    /// Rejects the request with a structured [`RemoteError`].
    pub fn reject(mut self, err: RemoteError) -> Result<()> {
        if self.answered {
            return Err(RpcError::AlreadySent);
        }
        self.answered = true;
        self.outbound
            .send(Message::Response {
                id: self.id,
                stream: 0,
                error: Some(err),
                data: None,
            })
            .map_err(|_| RpcError::Closed)
    }

    /// Opens a streaming response (`RESPONSE { stream: OPEN }`) and returns an
    /// [`OutgoingStream`] for writing `STREAM | RESPONSE | DATA` chunks.
    pub async fn create_response_stream(mut self) -> Result<OutgoingStream> {
        if self.answered {
            return Err(RpcError::AlreadySent);
        }
        self.answered = true;
        let inner = OutgoingStreamInner::new();
        self.outgoing_streams
            .lock()
            .await
            .insert(self.id, Arc::clone(&inner));
        // After the insert: the reader triggers the signal first and then looks for the stream, so one
        // of the two always sees a destroy that arrives now.
        if self.cancel.is_cancelled() {
            inner.mark_destroyed();
        }
        self.outbound
            .send(Message::Response {
                id: self.id,
                stream: STREAM_OPEN,
                error: None,
                data: None,
            })
            .map_err(|_| RpcError::Closed)?;
        Ok(OutgoingStream::new(
            self.id,
            STREAM_RESPONSE,
            inner,
            self.outbound.clone(),
        ))
    }
}

impl Drop for IncomingRequest {
    fn drop(&mut self) {
        if !self.answered && !self.cancel.is_cancelled() {
            let _ = self.outbound.send(Message::Response {
                id: self.id,
                stream: 0,
                error: Some(RemoteError::unknown_command(self.command)),
                data: None,
            });
        }
    }
}

/// Server-side handler for incoming peer requests and events.
pub trait Handler: Send + Sync + 'static {
    fn handle_request(&self, req: IncomingRequest) -> BoxFuture<'static, ()>;
    fn handle_event(&self, _event: IncomingEvent) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

struct NoopHandler;
impl Handler for NoopHandler {
    fn handle_request(&self, req: IncomingRequest) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            let cmd = req.command();
            let _ = req.reject(RemoteError::unknown_command(cmd));
        })
    }
}

type RequestCallback = Arc<dyn Fn(IncomingRequest) -> BoxFuture<'static, ()> + Send + Sync>;
type EventCallback = Arc<dyn Fn(IncomingEvent) -> BoxFuture<'static, ()> + Send + Sync>;

/// Command-ID dispatcher implementing [`Handler`].
#[derive(Default)]
pub struct CommandRouter {
    requests: HashMap<u64, RequestCallback>,
    events: HashMap<u64, EventCallback>,
}

impl CommandRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn on_request<F, Fut>(&mut self, command: u64, f: F)
    where
        F: Fn(IncomingRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.requests
            .insert(command, Arc::new(move |req| Box::pin(f(req))));
    }

    pub fn on_event<F, Fut>(&mut self, command: u64, f: F)
    where
        F: Fn(IncomingEvent) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.events
            .insert(command, Arc::new(move |ev| Box::pin(f(ev))));
    }
}

impl Handler for CommandRouter {
    fn handle_request(&self, req: IncomingRequest) -> BoxFuture<'static, ()> {
        if let Some(cb) = self.requests.get(&req.command()).cloned() {
            cb(req)
        } else {
            Box::pin(async move {
                let cmd = req.command();
                let _ = req.reject(RemoteError::unknown_command(cmd));
            })
        }
    }

    fn handle_event(&self, event: IncomingEvent) -> BoxFuture<'static, ()> {
        if let Some(cb) = self.events.get(&event.command).cloned() {
            cb(event)
        } else {
            Box::pin(async {})
        }
    }
}

enum PendingOutbound {
    Unary(oneshot::Sender<Result<Bytes>>),
    Stream(Arc<IncomingStreamInner>),
}

/// Handle to a live multiplexed `bare-rpc` session. Cheaply cloneable and
/// safe to share across tasks and threads.
#[derive(Clone)]
pub struct Rpc {
    next_id: Arc<AtomicU64>,
    closed: Arc<AtomicBool>,
    opts: Options,
    outbound: mpsc::UnboundedSender<Message>,
    pending: Arc<Mutex<HashMap<u64, PendingOutbound>>>,
}

impl Rpc {
    /// Starts an RPC session over raw byte channels (`tx` writes encoded frames
    /// to the peer; `rx` yields raw byte chunks received from the peer).
    pub fn from_channels(
        tx: mpsc::UnboundedSender<Bytes>,
        rx: mpsc::UnboundedReceiver<Bytes>,
        handler: Arc<dyn Handler>,
        opts: Options,
    ) -> Self {
        let (msg_tx, mut msg_rx) = mpsc::unbounded_channel::<Message>();
        let closed = Arc::new(AtomicBool::new(false));
        let pending: Arc<Mutex<HashMap<u64, PendingOutbound>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let incoming_req_streams: Arc<Mutex<HashMap<u64, Arc<IncomingStreamInner>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let outgoing_resp_streams: Arc<Mutex<HashMap<u64, Arc<OutgoingStreamInner>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let active_cancels: Arc<Mutex<HashMap<u64, CancelSignal>>> =
            Arc::new(Mutex::new(HashMap::new()));

        // Writer task: encodes outbound messages into framed bytes in order.
        let closed_w = Arc::clone(&closed);
        tokio::spawn(async move {
            while let Some(msg) = msg_rx.recv().await {
                let frame = encode_frame(&msg);
                if tx.send(frame).is_err() {
                    break;
                }
            }
            closed_w.store(true, Ordering::SeqCst);
        });

        // Reader task: splits incoming bytes into frames and dispatches concurrently.
        let rpc_outbound = msg_tx.clone();
        let pending_r = Arc::clone(&pending);
        let closed_r = Arc::clone(&closed);
        tokio::spawn(async move {
            let mut splitter = FrameSplitter::new(opts.max_frame_size);
            let mut rx = rx;
            let mut session_err: Option<RpcError> = None;

            while let Some(chunk) = rx.recv().await {
                let messages = match splitter.push(&chunk) {
                    Ok(msgs) => msgs,
                    Err(err) => {
                        session_err = Some(err);
                        break;
                    }
                };
                for msg in messages {
                    match msg {
                        Message::Request {
                            id,
                            command,
                            stream,
                            data,
                        } => {
                            if id == 0 {
                                let h = Arc::clone(&handler);
                                let ev = IncomingEvent {
                                    command,
                                    data: data.unwrap_or_default(),
                                };
                                tokio::spawn(async move {
                                    h.handle_event(ev).await;
                                });
                                continue;
                            }
                            let req_stream = if stream == STREAM_OPEN {
                                let inner = IncomingStreamInner::new(
                                    id,
                                    STREAM_REQUEST,
                                    opts.max_buffered_bytes,
                                    rpc_outbound.clone(),
                                );
                                incoming_req_streams
                                    .lock()
                                    .await
                                    .insert(id, Arc::clone(&inner));
                                let _ = rpc_outbound.send(Message::Stream {
                                    id,
                                    flags: STREAM_REQUEST | STREAM_OPEN,
                                    error: None,
                                    data: None,
                                });
                                Some(IncomingStream::new(inner))
                            } else {
                                None
                            };
                            let cancel = CancelSignal::new();
                            active_cancels.lock().await.insert(id, cancel.clone());
                            let req = IncomingRequest {
                                id,
                                command,
                                data,
                                request_stream: req_stream,
                                cancel,
                                outbound: rpc_outbound.clone(),
                                outgoing_streams: Arc::clone(&outgoing_resp_streams),
                                answered: false,
                            };
                            let h = Arc::clone(&handler);
                            let cancels_done = Arc::clone(&active_cancels);
                            let out_done = Arc::clone(&outgoing_resp_streams);
                            tokio::spawn(async move {
                                h.handle_request(req).await;
                                cancels_done.lock().await.remove(&id);
                                out_done.lock().await.remove(&id);
                            });
                        }
                        Message::Response {
                            id,
                            stream,
                            error,
                            data,
                        } => {
                            if id == 0 {
                                session_err = Some(RpcError::MalformedFrame(
                                    "response with id 0".into(),
                                ));
                                break;
                            }
                            let entry = pending_r.lock().await.remove(&id);
                            match entry {
                                Some(PendingOutbound::Unary(tx_one)) => {
                                    if let Some(err) = error {
                                        let _ = tx_one.send(Err(RpcError::Remote(err)));
                                    } else if stream != 0 {
                                        let _ = rpc_outbound.send(Message::Stream {
                                            id,
                                            flags: STREAM_RESPONSE | STREAM_DESTROY,
                                            error: None,
                                            data: None,
                                        });
                                        let _ = tx_one.send(Err(RpcError::UnexpectedStream));
                                    } else {
                                        let _ = tx_one.send(Ok(data.unwrap_or_default()));
                                    }
                                }
                                Some(PendingOutbound::Stream(inner)) => {
                                    if let Some(err) = error {
                                        inner.push_error(RpcError::Remote(err)).await;
                                    } else if stream == STREAM_OPEN && inner.is_abandoned() {
                                        // The first destroy may have come before the peer had a stream.
                                        let _ = rpc_outbound.send(Message::Stream {
                                            id,
                                            flags: STREAM_RESPONSE | STREAM_DESTROY,
                                            error: None,
                                            data: None,
                                        });
                                    } else if stream == STREAM_OPEN {
                                        // Re-insert so subsequent STREAM frames route to `inner`.
                                        pending_r
                                            .lock()
                                            .await
                                            .insert(id, PendingOutbound::Stream(inner));
                                        let _ = rpc_outbound.send(Message::Stream {
                                            id,
                                            flags: STREAM_RESPONSE | STREAM_OPEN,
                                            error: None,
                                            data: None,
                                        });
                                    } else {
                                        if let Some(bytes) = data {
                                            if !bytes.is_empty() {
                                                let _ = inner.push_data(bytes).await;
                                            }
                                        }
                                        inner.push_end().await;
                                    }
                                }
                                None => {}
                            }
                        }
                        Message::Stream {
                            id,
                            flags,
                            error,
                            data,
                        } => {
                            if id == 0 {
                                session_err = Some(RpcError::MalformedFrame(
                                    "stream frame with id 0".into(),
                                ));
                                break;
                            }
                            let is_response = (flags & STREAM_RESPONSE) != 0;
                            let is_request = (flags & STREAM_REQUEST) != 0;

                            if is_response {
                                // Response-direction control frames from client -> server (PAUSE/RESUME/DESTROY)
                                let closing = (flags & (STREAM_DESTROY | STREAM_CLOSE)) != 0;
                                // The reader of our stream ends it with DESTROY, maybe before the handler
                                // has opened it. CLOSE comes from the writer of a stream that we read.
                                if (flags & STREAM_DESTROY) != 0 {
                                    let maybe_cancel = active_cancels.lock().await.get(&id).cloned();
                                    if let Some(cancel) = maybe_cancel {
                                        let reason = error
                                            .clone()
                                            .unwrap_or_else(|| RemoteError::cancelled("stream destroyed by peer"));
                                        cancel.trigger(reason).await;
                                    }
                                }
                                let maybe_out = {
                                    let mut map = outgoing_resp_streams.lock().await;
                                    if closing {
                                        map.remove(&id)
                                    } else {
                                        map.get(&id).cloned()
                                    }
                                };
                                if let Some(out_inner) = maybe_out {
                                    if (flags & STREAM_PAUSE) != 0 {
                                        out_inner.set_paused(true);
                                    }
                                    if (flags & STREAM_RESUME) != 0 {
                                        out_inner.set_paused(false);
                                    }
                                    if closing {
                                        out_inner.mark_destroyed();
                                    }
                                }
                                // Response-direction data/end/error from server -> client
                                let maybe_in = match pending_r.lock().await.get(&id) {
                                    Some(PendingOutbound::Stream(s)) => Some(Arc::clone(s)),
                                    _ => None,
                                };
                                if let Some(in_inner) = maybe_in {
                                    if (flags & STREAM_ERROR) != 0 {
                                        let err = error.unwrap_or_else(|| RemoteError::new("stream error"));
                                        in_inner.push_error(RpcError::Remote(err)).await;
                                        pending_r.lock().await.remove(&id);
                                    } else if (flags & STREAM_DESTROY) != 0 {
                                        in_inner
                                            .push_error(RpcError::Cancelled(
                                                RemoteError::cancelled("stream destroyed by peer"),
                                            ))
                                            .await;
                                        pending_r.lock().await.remove(&id);
                                    } else {
                                        if (flags & STREAM_DATA) != 0 {
                                            if let Some(bytes) = data {
                                                if let Err(overflow) = in_inner.push_data(bytes).await {
                                                    session_err = Some(overflow);
                                                    break;
                                                }
                                            }
                                        }
                                        if (flags & (STREAM_END | STREAM_CLOSE)) != 0 {
                                            in_inner.push_end().await;
                                            pending_r.lock().await.remove(&id);
                                        }
                                    }
                                }
                            } else if is_request {
                                let maybe_req_in =
                                    incoming_req_streams.lock().await.get(&id).cloned();
                                if let Some(in_inner) = maybe_req_in {
                                    if (flags & STREAM_ERROR) != 0 {
                                        let err = error.unwrap_or_else(|| RemoteError::new("request stream error"));
                                        in_inner.push_error(RpcError::Remote(err)).await;
                                        incoming_req_streams.lock().await.remove(&id);
                                    } else if (flags & STREAM_DESTROY) != 0 {
                                        in_inner
                                            .push_error(RpcError::Cancelled(
                                                RemoteError::cancelled("request stream destroyed"),
                                            ))
                                            .await;
                                        incoming_req_streams.lock().await.remove(&id);
                                    } else {
                                        if (flags & STREAM_DATA) != 0 {
                                            if let Some(bytes) = data {
                                                if let Err(overflow) = in_inner.push_data(bytes).await {
                                                    session_err = Some(overflow);
                                                    break;
                                                }
                                            }
                                        }
                                        if (flags & (STREAM_END | STREAM_CLOSE)) != 0 {
                                            in_inner.push_end().await;
                                            incoming_req_streams.lock().await.remove(&id);
                                        }
                                    }
                                }
                            }
                        }
                        Message::Cancel { id, error } => {
                            if id == 0 {
                                session_err = Some(RpcError::MalformedFrame(
                                    "cancel with id 0".into(),
                                ));
                                break;
                            }
                            let maybe_cancel = active_cancels.lock().await.get(&id).cloned();
                            if let Some(cancel) = maybe_cancel {
                                cancel.trigger(error.clone()).await;
                            }
                            let maybe_out = outgoing_resp_streams.lock().await.remove(&id);
                            if let Some(out_inner) = maybe_out {
                                out_inner.mark_destroyed();
                            }
                            let maybe_in = incoming_req_streams.lock().await.remove(&id);
                            if let Some(in_inner) = maybe_in {
                                in_inner.push_error(RpcError::Cancelled(error)).await;
                            }
                        }
                    }
                }
                if session_err.is_some() {
                    break;
                }
            }

            if session_err.is_none() && splitter.has_partial() {
                session_err = Some(RpcError::MalformedFrame(
                    "transport ended partway through a frame".into(),
                ));
            }
            closed_r.store(true, Ordering::SeqCst);

            let fail_reason = session_err
                .map(|e| e.to_string())
                .unwrap_or_else(|| "session closed".into());

            // Fail all pending outbound requests and streams.
            let drained: Vec<_> = pending_r.lock().await.drain().collect();
            for (_, item) in drained {
                match item {
                    PendingOutbound::Unary(tx_one) => {
                        let _ = tx_one.send(Err(RpcError::Closed));
                    }
                    PendingOutbound::Stream(inner) => {
                        inner.push_error(RpcError::Closed).await;
                    }
                }
            }
            // Cancel all running inbound handlers and streams.
            let cancels: Vec<_> = active_cancels.lock().await.drain().collect();
            for (_, cancel) in cancels {
                cancel
                    .trigger(RemoteError::cancelled(fail_reason.clone()))
                    .await;
            }
            for (_, out) in outgoing_resp_streams.lock().await.drain() {
                out.mark_destroyed();
            }
            for (_, inp) in incoming_req_streams.lock().await.drain() {
                inp.push_error(RpcError::Closed).await;
            }
        });

        Self {
            next_id: Arc::new(AtomicU64::new(1)),
            closed,
            opts,
            outbound: msg_tx,
            pending,
        }
    }

    /// Starts an RPC session over any Tokio `AsyncRead + AsyncWrite` stream.
    pub fn from_async_io<R, W>(
        mut reader: R,
        mut writer: W,
        handler: Arc<dyn Handler>,
        opts: Options,
    ) -> Self
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (in_tx, in_rx) = mpsc::unbounded_channel::<Bytes>();
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Bytes>();

        tokio::spawn(async move {
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                match reader.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if in_tx.send(Bytes::copy_from_slice(&buf[..n])).is_err() {
                            break;
                        }
                    }
                }
            }
        });

        tokio::spawn(async move {
            while let Some(frame) = out_rx.recv().await {
                if writer.write_all(&frame).await.is_err() {
                    break;
                }
            }
            let _ = writer.flush().await;
        });

        Self::from_channels(out_tx, in_rx, handler, opts)
    }

    /// Starts an RPC session over blocking `std::io::Read + Write` handles
    /// (such as `bare-stow-host-rust`'s `Ipc`), using dedicated I/O threads.
    pub fn from_blocking_io<R, W>(
        mut reader: R,
        mut writer: W,
        handler: Arc<dyn Handler>,
        opts: Options,
    ) -> Self
    where
        R: Read + Send + 'static,
        W: Write + Send + 'static,
    {
        let (in_tx, in_rx) = mpsc::unbounded_channel::<Bytes>();
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Bytes>();

        let _ = std::thread::Builder::new()
            .name("bare-rpc-read".into())
            .spawn(move || {
                let mut buf = vec![0u8; 64 * 1024];
                loop {
                    match reader.read(&mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            if in_tx.send(Bytes::copy_from_slice(&buf[..n])).is_err() {
                                break;
                            }
                        }
                    }
                }
            });

        let _ = std::thread::Builder::new()
            .name("bare-rpc-write".into())
            .spawn(move || {
                while let Some(frame) = out_rx.blocking_recv() {
                    if writer.write_all(&frame).is_err() {
                        break;
                    }
                }
                let _ = writer.flush();
            });

        Self::from_channels(out_tx, in_rx, handler, opts)
    }

    /// Creates a client-only session that rejects incoming requests with `UNKNOWN_COMMAND`.
    pub fn client_from_channels(
        tx: mpsc::UnboundedSender<Bytes>,
        rx: mpsc::UnboundedReceiver<Bytes>,
        opts: Options,
    ) -> Self {
        Self::from_channels(tx, rx, Arc::new(NoopHandler), opts)
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Sends a unary request and waits for its single binary reply.
    pub async fn request(&self, command: u64, data: Bytes) -> Result<Bytes> {
        if self.is_closed() {
            return Err(RpcError::Closed);
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut map = self.pending.lock().await;
            if map.len() >= self.opts.max_pending_responses {
                return Err(RpcError::TooManyPending {
                    limit: self.opts.max_pending_responses,
                });
            }
            map.insert(id, PendingOutbound::Unary(tx));
        }
        if self
            .outbound
            .send(Message::Request {
                id,
                command,
                stream: 0,
                data: Some(data),
            })
            .is_err()
        {
            self.pending.lock().await.remove(&id);
            return Err(RpcError::Closed);
        }
        match rx.await {
            Ok(res) => res,
            Err(_) => Err(RpcError::Closed),
        }
    }

    /// Sends a request expecting a streaming response (`media-read`, `control-stream`).
    /// Dropping the returned [`IncomingStream`] before EOF sends `STREAM | DESTROY`.
    pub async fn request_stream(&self, command: u64, data: Bytes) -> Result<IncomingStream> {
        if self.is_closed() {
            return Err(RpcError::Closed);
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let inner = IncomingStreamInner::new(
            id,
            STREAM_RESPONSE,
            self.opts.max_buffered_bytes,
            self.outbound.clone(),
        );
        {
            let mut map = self.pending.lock().await;
            if map.len() >= self.opts.max_pending_responses {
                return Err(RpcError::TooManyPending {
                    limit: self.opts.max_pending_responses,
                });
            }
            map.insert(id, PendingOutbound::Stream(Arc::clone(&inner)));
        }
        if self
            .outbound
            .send(Message::Request {
                id,
                command,
                stream: 0,
                data: Some(data),
            })
            .is_err()
        {
            self.pending.lock().await.remove(&id);
            return Err(RpcError::Closed);
        }
        Ok(IncomingStream::new(inner))
    }

    /// Sends a fire-and-forget event (`id == 0`).
    pub fn event(&self, command: u64, data: Bytes) -> Result<()> {
        if self.is_closed() {
            return Err(RpcError::Closed);
        }
        self.outbound
            .send(Message::Request {
                id: 0,
                command,
                stream: 0,
                data: Some(data),
            })
            .map_err(|_| RpcError::Closed)
    }
}
