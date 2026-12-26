use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use tokio::sync::{Mutex, Notify, mpsc};

use crate::error::{RemoteError, Result, RpcError};
use crate::session::{PendingOutbound, StreamMap};
use crate::wire::{
    HIGH_WATER_MARK, Message, STREAM_CLOSE, STREAM_DATA, STREAM_DESTROY, STREAM_END, STREAM_ERROR,
    STREAM_PAUSE, STREAM_RESUME,
};

#[derive(Debug)]
enum Chunk {
    Data(Bytes),
    End,
    Err(RpcError),
}

struct InboxState {
    queue: VecDeque<Chunk>,
    buffered: usize,
    paused: bool,
    closed: bool,
}

/// Shared state for an incoming stream owned by the session reader and the consumer.
pub(crate) struct IncomingStreamInner {
    id: u64,
    direction: u64,
    max_buffered_bytes: usize,
    state: Mutex<InboxState>,
    notify: Notify,
    outbound: mpsc::UnboundedSender<Message>,
    destroyed: AtomicBool,
}

impl IncomingStreamInner {
    pub(crate) fn new(
        id: u64,
        direction: u64,
        max_buffered_bytes: usize,
        outbound: mpsc::UnboundedSender<Message>,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            direction,
            max_buffered_bytes,
            state: Mutex::new(InboxState {
                queue: VecDeque::new(),
                buffered: 0,
                paused: false,
                closed: false,
            }),
            notify: Notify::new(),
            outbound,
            destroyed: AtomicBool::new(false),
        })
    }

    pub(crate) fn is_destroyed(&self) -> bool {
        self.destroyed.load(Ordering::SeqCst)
    }

    // The consumer can drop concurrently with the peer's END or CLOSE.
    fn destroy(&self, error: Option<RemoteError>) {
        if self.destroyed.swap(true, Ordering::SeqCst) {
            return;
        }
        let flags =
            self.direction | STREAM_DESTROY | if error.is_some() { STREAM_ERROR } else { 0 };
        let _ = self.outbound.send(Message::Stream {
            id: self.id,
            flags,
            error,
            data: None,
        });
    }

    pub(crate) async fn push_data(&self, data: Bytes) -> Result<()> {
        let mut st = self.state.lock().await;
        if st.closed || self.is_destroyed() {
            return Ok(());
        }
        let next_buf = st.buffered.saturating_add(data.len());
        if next_buf > self.max_buffered_bytes {
            st.closed = true;
            self.destroy(Some(RemoteError::new("stream buffer overflow")));
            st.queue.push_back(Chunk::Err(RpcError::StreamOverflow {
                buffered: next_buf,
                limit: self.max_buffered_bytes,
            }));
            self.notify.notify_waiters();
            return Err(RpcError::StreamOverflow {
                buffered: next_buf,
                limit: self.max_buffered_bytes,
            });
        }
        st.buffered = next_buf;
        st.queue.push_back(Chunk::Data(data));
        let should_pause = !st.paused && st.buffered >= HIGH_WATER_MARK;
        if should_pause {
            st.paused = true;
        }
        drop(st);
        if should_pause {
            let _ = self.outbound.send(Message::Stream {
                id: self.id,
                flags: self.direction | STREAM_PAUSE,
                error: None,
                data: None,
            });
        }
        self.notify.notify_waiters();
        Ok(())
    }

    pub(crate) async fn push_end(&self) {
        let mut st = self.state.lock().await;
        if st.closed {
            return;
        }
        st.closed = true;
        self.destroy(None);
        st.queue.push_back(Chunk::End);
        drop(st);
        self.notify.notify_waiters();
    }

    pub(crate) async fn push_error(&self, err: RpcError) {
        let mut st = self.state.lock().await;
        if st.closed {
            return;
        }
        st.closed = true;
        self.destroy(match &err {
            RpcError::Remote(reason) | RpcError::Cancelled(reason) => Some(reason.clone()),
            _ => None,
        });
        st.queue.push_back(Chunk::Err(err));
        drop(st);
        self.notify.notify_waiters();
    }
}

/// Consumer handle for a streaming `bare-rpc` request body or response body.
/// EOF, error, cancellation and drop all release the stream with `STREAM | DESTROY`.
/// It never sends `CANCEL`: `bare-rpc` 1.x (nested in `hrpc` 4.3) closes the channel on that type.
pub struct IncomingStream {
    inner: Arc<IncomingStreamInner>,
    pending: Option<Arc<StreamMap<PendingOutbound>>>,
    finished: bool,
}

impl IncomingStream {
    pub(crate) fn new(
        inner: Arc<IncomingStreamInner>,
        pending: Option<Arc<StreamMap<PendingOutbound>>>,
    ) -> Self {
        Self {
            inner,
            pending,
            finished: false,
        }
    }

    /// Reads the next chunk from the stream, or `None` on clean EOF.
    pub async fn next(&mut self) -> Option<Result<Bytes>> {
        if self.finished {
            return None;
        }
        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut st = self.inner.state.lock().await;
                if let Some(chunk) = st.queue.pop_front() {
                    match chunk {
                        Chunk::Data(bytes) => {
                            st.buffered = st.buffered.saturating_sub(bytes.len());
                            let should_resume =
                                !st.closed && st.paused && st.buffered <= HIGH_WATER_MARK / 2;
                            if should_resume {
                                st.paused = false;
                            }
                            drop(st);
                            if should_resume {
                                let _ = self.inner.outbound.send(Message::Stream {
                                    id: self.inner.id,
                                    flags: self.inner.direction | STREAM_RESUME,
                                    error: None,
                                    data: None,
                                });
                            }
                            return Some(Ok(bytes));
                        }
                        Chunk::End => {
                            self.finished = true;
                            return None;
                        }
                        Chunk::Err(err) => {
                            self.finished = true;
                            return Some(Err(err));
                        }
                    }
                }
            }
            notified.await;
        }
    }

    /// Explicitly cancels the stream with `reason`, notifying the remote peer immediately.
    pub fn cancel(mut self, reason: RemoteError) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.abandon(reason);
    }

    fn abandon(&self, reason: RemoteError) {
        if let Some(pending) = &self.pending {
            pending.lock().remove(&self.inner.id);
        }
        self.inner.destroy(Some(reason));
    }
}

impl Drop for IncomingStream {
    fn drop(&mut self) {
        if !self.finished && !self.inner.is_destroyed() {
            self.abandon(RemoteError::cancelled("stream dropped"));
        }
    }
}

/// Shared flow-control state for an outbound stream (pause/resume/destroy).
pub(crate) struct OutgoingStreamInner {
    paused: AtomicBool,
    destroyed: AtomicBool,
    notify: Notify,
}

impl OutgoingStreamInner {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            paused: AtomicBool::new(false),
            destroyed: AtomicBool::new(false),
            notify: Notify::new(),
        })
    }

    pub(crate) fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::SeqCst);
        if !paused {
            self.notify.notify_waiters();
        }
    }

    pub(crate) fn mark_destroyed(&self) {
        self.destroyed.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    pub(crate) fn is_destroyed(&self) -> bool {
        self.destroyed.load(Ordering::SeqCst)
    }
}

/// Producer handle for writing streaming chunks (`STREAM | DATA`) with automatic
/// peer backpressure (`PAUSE`/`RESUME`) and cancellation awareness.
pub struct OutgoingStream {
    id: u64,
    direction: u64,
    inner: Arc<OutgoingStreamInner>,
    outbound: mpsc::UnboundedSender<Message>,
    writers: Arc<StreamMap<Arc<OutgoingStreamInner>>>,
    ended: bool,
}

impl OutgoingStream {
    pub(crate) fn new(
        id: u64,
        direction: u64,
        inner: Arc<OutgoingStreamInner>,
        outbound: mpsc::UnboundedSender<Message>,
        writers: Arc<StreamMap<Arc<OutgoingStreamInner>>>,
    ) -> Self {
        Self {
            id,
            direction,
            inner,
            outbound,
            writers,
            ended: false,
        }
    }

    pub fn is_closed(&self) -> bool {
        self.ended || self.inner.is_destroyed()
    }

    /// Resolves as soon as the peer cancels or destroys this stream.
    /// Prefer this wait for open streams: older servers only notify the request
    /// signal on `CANCEL` or disconnect, not on a reader's `DESTROY`.
    pub async fn cancelled(&self) {
        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inner.is_destroyed() {
                return;
            }
            notified.await;
        }
    }

    /// Writes one chunk, waiting if the peer sent `PAUSE`, and failing if the
    /// peer cancelled or destroyed the stream.
    pub async fn write(&mut self, data: Bytes) -> Result<()> {
        if self.ended {
            return Err(RpcError::AlreadySent);
        }
        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inner.is_destroyed() {
                self.ended = true;
                return Err(RpcError::Cancelled(RemoteError::cancelled(
                    "peer closed stream",
                )));
            }
            if !self.inner.paused.load(Ordering::SeqCst) {
                break;
            }
            notified.await;
        }
        self.outbound
            .send(Message::Stream {
                id: self.id,
                flags: self.direction | STREAM_DATA,
                error: None,
                data: Some(data),
            })
            .map_err(|_| RpcError::Closed)
    }

    /// Ends the stream cleanly (`STREAM | END`).
    pub async fn finish(mut self) -> Result<()> {
        if self.ended {
            return Ok(());
        }
        self.ended = true;
        if self.inner.is_destroyed() {
            return Ok(());
        }
        self.outbound
            .send(Message::Stream {
                id: self.id,
                flags: self.direction | STREAM_END,
                error: None,
                data: None,
            })
            .map_err(|_| RpcError::Closed)
    }

    /// Aborts the writer with `STREAM | CLOSE | ERROR`. Only readers send `DESTROY`.
    pub async fn abort(mut self, err: RemoteError) -> Result<()> {
        if self.is_closed() {
            return Ok(());
        }
        self.ended = true;
        self.outbound
            .send(Message::Stream {
                id: self.id,
                flags: self.direction | STREAM_CLOSE | STREAM_ERROR,
                error: Some(err),
                data: None,
            })
            .map_err(|_| RpcError::Closed)
    }
}

impl Drop for OutgoingStream {
    fn drop(&mut self) {
        // A handler can hand its writer to another task before returning.
        self.writers.lock().remove(&self.id);
        if !self.ended && !self.inner.is_destroyed() {
            self.ended = true;
            let _ = self.outbound.send(Message::Stream {
                id: self.id,
                flags: self.direction | STREAM_END,
                error: None,
                data: None,
            });
        }
    }
}
