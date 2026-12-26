//! Cross-language wire conformance tests against `holepunchto/bare-rpc-test`
//! fixtures plus live session tests (unary, streaming, backpressure, CANCEL = 4).

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bare_rpc::{
    Bytes, CommandRouter, DEFAULT_MAX_FRAME_SIZE, FrameSplitter, Message, Options, RemoteError,
    Rpc, RpcError, STREAM_CLOSE, STREAM_DESTROY, STREAM_END, STREAM_ERROR, STREAM_OPEN,
    STREAM_PAUSE, STREAM_RESPONSE, decode_frame, encode_frame,
};
use serde::Deserialize;
use tokio::sync::{Notify, mpsc};

fn from_hex(s: &str) -> Vec<u8> {
    assert_eq!(s.len() % 2, 0, "odd hex string");
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("valid hex"))
        .collect()
}

fn to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

#[derive(Debug, Deserialize)]
struct ErrorDesc {
    message: String,
    code: String,
    errno: i64,
}

#[derive(Debug, Deserialize)]
struct MsgDesc {
    #[serde(rename = "type")]
    msg_type: u64,
    id: u64,
    command: Option<u64>,
    stream: Option<u64>,
    error: Option<ErrorDesc>,
    data: Option<String>,
}

impl MsgDesc {
    fn into_message(self) -> Message {
        let data = self.data.map(|h| Bytes::from(from_hex(&h)));
        let error = self.error.map(|e| RemoteError {
            message: e.message,
            code: e.code,
            errno: e.errno,
        });
        match self.msg_type {
            1 => Message::Request {
                id: self.id,
                command: self.command.unwrap_or(0),
                stream: self.stream.unwrap_or(0),
                data,
            },
            2 => Message::Response {
                id: self.id,
                stream: self.stream.unwrap_or(0),
                error,
                data,
            },
            3 => Message::Stream {
                id: self.id,
                flags: self.stream.unwrap_or(0),
                error,
                data,
            },
            4 => Message::Cancel {
                id: self.id,
                error: error.unwrap_or_else(|| RemoteError::new("")),
            },
            other => panic!("unexpected fixture type {other}"),
        }
    }
}

#[derive(Debug, Deserialize)]
struct MessageEntry {
    note: String,
    descriptor: MsgDesc,
}

fn fixtures_dir() -> &'static Path {
    Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/fixtures"))
}

fn verify_roundtrip_family(family: &str) {
    let frames_raw = std::fs::read_to_string(fixtures_dir().join(family).join("frames.json"))
        .expect("read frames.json");
    let msgs_raw = std::fs::read_to_string(fixtures_dir().join(family).join("messages.json"))
        .expect("read messages.json");
    let frames: Vec<String> = serde_json::from_str(&frames_raw).expect("parse frames");
    let msgs: Vec<MessageEntry> = serde_json::from_str(&msgs_raw).expect("parse messages");
    assert_eq!(
        frames.len(),
        msgs.len(),
        "fixture count mismatch in {family}"
    );

    for (idx, (hex_frame, entry)) in frames.into_iter().zip(msgs).enumerate() {
        let expected_bytes = Bytes::from(from_hex(&hex_frame));
        let expected_msg = entry.descriptor.into_message();

        let (decoded, consumed) = decode_frame(expected_bytes.clone(), DEFAULT_MAX_FRAME_SIZE)
            .unwrap_or_else(|e| panic!("{family}[{idx}] ({}) decode failed: {e}", entry.note));
        assert_eq!(
            consumed,
            expected_bytes.len(),
            "{family}[{idx}] ({}) consumed mismatch",
            entry.note
        );
        assert_eq!(
            decoded, expected_msg,
            "{family}[{idx}] ({}) decoded mismatch",
            entry.note
        );

        let reencoded = encode_frame(&expected_msg);
        assert_eq!(
            to_hex(&reencoded),
            hex_frame,
            "{family}[{idx}] ({}) re-encode hex mismatch",
            entry.note
        );
    }
}

#[test]
fn conformance_envelope() {
    verify_roundtrip_family("envelope");
}

#[test]
fn conformance_error() {
    verify_roundtrip_family("error");
}

#[test]
fn conformance_boundary() {
    verify_roundtrip_family("boundary");
}

#[test]
fn conformance_decode_only() {
    #[derive(Deserialize)]
    struct CaseInput {
        bytes: String,
    }
    #[derive(Deserialize)]
    struct Case {
        id: String,
        input: CaseInput,
    }
    #[derive(Deserialize)]
    struct Answer {
        decodes: MsgDesc,
    }

    let cases: Vec<Case> = serde_json::from_str(
        &std::fs::read_to_string(fixtures_dir().join("decode-only/cases.json")).unwrap(),
    )
    .unwrap();
    let answers: HashMap<String, Answer> = serde_json::from_str(
        &std::fs::read_to_string(fixtures_dir().join("decode-only/answers.json")).unwrap(),
    )
    .unwrap();

    for case in cases {
        let raw = Bytes::from(from_hex(&case.input.bytes));
        let (decoded, consumed) = decode_frame(raw.clone(), DEFAULT_MAX_FRAME_SIZE)
            .unwrap_or_else(|e| panic!("decode-only {} failed: {e}", case.id));
        assert_eq!(consumed, raw.len());
        let expected = answers.get(&case.id).unwrap();
        assert_eq!(
            decoded,
            MsgDesc {
                msg_type: expected.decodes.msg_type,
                id: expected.decodes.id,
                command: expected.decodes.command,
                stream: expected.decodes.stream,
                error: expected.decodes.error.as_ref().map(|e| ErrorDesc {
                    message: e.message.clone(),
                    code: e.code.clone(),
                    errno: e.errno,
                }),
                data: expected.decodes.data.clone(),
            }
            .into_message(),
            "decode-only {} mismatch",
            case.id
        );
    }
}

#[test]
fn conformance_negative() {
    #[derive(Deserialize)]
    struct CaseInput {
        bytes: String,
    }
    #[derive(Deserialize)]
    struct Case {
        id: String,
        input: CaseInput,
    }

    let cases: Vec<Case> = serde_json::from_str(
        &std::fs::read_to_string(fixtures_dir().join("negative/cases.json")).unwrap(),
    )
    .unwrap();
    for case in cases {
        let raw = Bytes::from(from_hex(&case.input.bytes));
        let res = decode_frame(raw, DEFAULT_MAX_FRAME_SIZE);
        assert!(
            res.is_err(),
            "negative case {} unexpectedly decoded: {:?}",
            case.id,
            res
        );
    }
}

#[test]
fn conformance_sequence() {
    #[derive(Deserialize)]
    struct SeqAnswer {
        hex: String,
        decodes: Vec<MsgDesc>,
    }

    let answers: HashMap<String, SeqAnswer> = serde_json::from_str(
        &std::fs::read_to_string(fixtures_dir().join("sequence/answers.json")).unwrap(),
    )
    .unwrap();

    for (name, seq) in answers {
        let raw = from_hex(&seq.hex);
        // Feed 1 byte at a time to stress chunk boundaries in FrameSplitter.
        let mut splitter = FrameSplitter::new(DEFAULT_MAX_FRAME_SIZE);
        let mut got = Vec::new();
        for b in &raw {
            got.extend(splitter.push(&[*b]).unwrap());
        }
        assert!(
            !splitter.has_partial(),
            "sequence {name} left partial bytes"
        );
        let expected: Vec<Message> = seq.decodes.into_iter().map(MsgDesc::into_message).collect();
        assert_eq!(got, expected, "sequence {name} mismatch");
    }
}

#[test]
fn cancel_v2_roundtrip() {
    let msg = Message::Cancel {
        id: 42,
        error: RemoteError::with_code("aborted by client", "CANCELLED", 0),
    };
    let encoded = encode_frame(&msg);
    let (decoded, consumed) = decode_frame(encoded.clone(), DEFAULT_MAX_FRAME_SIZE).unwrap();
    assert_eq!(consumed, encoded.len());
    assert_eq!(decoded, msg);
}

#[tokio::test]
async fn live_session_unary_streaming_and_cancel() {
    let (c2s_tx, c2s_rx) = mpsc::unbounded_channel();
    let (s2c_tx, s2c_rx) = mpsc::unbounded_channel();

    let server_cancelled = Arc::new(Notify::new());
    let server_cancelled_clone = Arc::clone(&server_cancelled);

    let mut router = CommandRouter::new();
    // cmd 1: echo unary
    router.on_request(1, |mut req| async move {
        let data = req.into_data();
        let _ = req.reply(data);
    });
    // cmd 2: stream 32 chunks of 4 KiB
    router.on_request(2, |req| async move {
        let mut out = req.create_response_stream().await.unwrap();
        for i in 0u8..32 {
            out.write(Bytes::from(vec![i; 4096])).await.unwrap();
        }
        out.finish().await.unwrap();
    });
    // cmd 3: infinite stream cancelled by client
    router.on_request(3, move |req| {
        let notified = Arc::clone(&server_cancelled_clone);
        async move {
            let cancel = req.cancel_signal();
            let mut out = req.create_response_stream().await.unwrap();
            let _ = out.write(Bytes::from_static(b"first-chunk")).await;
            cancel.cancelled().await;
            notified.notify_one();
        }
    });

    let _server = Rpc::from_channels(s2c_tx, c2s_rx, Arc::new(router), Options::default());
    let client = Rpc::client_from_channels(c2s_tx, s2c_rx, Options::default());

    // 1. Unary echo
    let reply = client
        .request(1, Bytes::from_static(b"hello-rpc"))
        .await
        .unwrap();
    assert_eq!(reply, Bytes::from_static(b"hello-rpc"));

    // 2. Streaming 128 KiB with automatic PAUSE/RESUME backpressure
    let mut stream = client.request_stream(2, Bytes::new()).await.unwrap();
    let mut total = 0usize;
    let mut idx = 0u8;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.unwrap();
        assert_eq!(chunk.len(), 4096);
        assert!(chunk.iter().all(|&b| b == idx));
        idx += 1;
        total += chunk.len();
    }
    assert_eq!(total, 32 * 4096);

    // 3. Ending a stream early reaches the server handler promptly
    let mut cancel_stream = client.request_stream(3, Bytes::new()).await.unwrap();
    let first = cancel_stream.next().await.unwrap().unwrap();
    assert_eq!(first, Bytes::from_static(b"first-chunk"));
    drop(cancel_stream);
    tokio::time::timeout(Duration::from_secs(1), server_cancelled.notified())
        .await
        .expect("server handler must observe the end promptly");

    // 4. Unknown command returns RemoteError
    let err = client.request(999, Bytes::new()).await.unwrap_err();
    match err {
        RpcError::Remote(re) => assert_eq!(re.code, "UNKNOWN_COMMAND"),
        other => panic!("expected Remote UNKNOWN_COMMAND, got {other:?}"),
    }
}

async fn next_frame(rx: &mut mpsc::UnboundedReceiver<Bytes>) -> Message {
    let bytes = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("missing frame")
        .expect("transport closed");
    decode_frame(bytes, DEFAULT_MAX_FRAME_SIZE).unwrap().0
}

fn lifecycle_pair(router: CommandRouter, max_pending_responses: usize) -> (Rpc, Rpc) {
    let (tx, rx) = mpsc::unbounded_channel();
    let (peer_tx, peer_rx) = mpsc::unbounded_channel();
    let opts = Options {
        max_pending_responses,
        ..Options::default()
    };
    let server = Rpc::from_channels(peer_tx, rx, Arc::new(router), Options::default());
    (Rpc::client_from_channels(tx, peer_rx, opts), server)
}

#[tokio::test]
async fn capacity_recovers() {
    let mut router = CommandRouter::new();
    router.on_request(1, |req| async move {
        let mut out = req.create_response_stream().await.unwrap();
        if out.write(Bytes::from_static(b"ready")).await.is_ok() {
            out.cancelled().await;
        }
    });
    router.on_request(2, |req| async move {
        req.reply(Bytes::from_static(b"ok")).unwrap();
    });
    let (client, _server) = lifecycle_pair(router, 1);
    for wait_for_open in [false, true] {
        let mut reader = client.request_stream(1, Bytes::new()).await.unwrap();
        if wait_for_open {
            assert_eq!(reader.next().await.unwrap().unwrap(), b"ready"[..]);
        }
        drop(reader);
        let reply = client.request(2, Bytes::new()).await.unwrap();
        assert_eq!(reply, b"ok"[..]);
    }
}

#[tokio::test]
async fn handed_off_writer_stops() {
    let (handoff, mut writers) = mpsc::unbounded_channel();
    let mut router = CommandRouter::new();
    router.on_request(1, move |req| {
        let handoff = handoff.clone();
        async move {
            let out = req.create_response_stream().await.unwrap();
            handoff.send(out).unwrap();
        }
    });
    router.on_request(2, |req| async move { req.reply(Bytes::new()).unwrap() });
    let (client, _server) = lifecycle_pair(router, 2);
    let mut reader = client.request_stream(1, Bytes::new()).await.unwrap();
    let mut writer = writers.recv().await.unwrap();
    writer.write(Bytes::from_static(b"ready")).await.unwrap();
    assert_eq!(reader.next().await.unwrap().unwrap(), b"ready"[..]);
    drop(reader);
    // The reply fences DESTROY without closing the transport.
    client.request(2, Bytes::new()).await.unwrap();
    let write = writer.write(Bytes::from_static(b"late")).await;
    assert!(
        matches!(write, Err(RpcError::Cancelled(_))),
        "post-destroy write returned {write:?}"
    );
}

#[tokio::test]
async fn reader_destroys_on_end_close_and_error_without_cancel() {
    for action in [STREAM_END, STREAM_CLOSE, STREAM_CLOSE | STREAM_ERROR] {
        let (tx, mut frames) = mpsc::unbounded_channel();
        let (peer, rx) = mpsc::unbounded_channel();
        let client = Rpc::client_from_channels(tx, rx, Options::default());
        let mut reader = client.request_stream(1, Bytes::new()).await.unwrap();
        assert!(matches!(
            next_frame(&mut frames).await,
            Message::Request { id: 1, .. }
        ));
        let error = (action & STREAM_ERROR != 0).then(|| RemoteError::new("write failed"));
        peer.send(encode_frame(&Message::Stream {
            id: 1,
            flags: STREAM_RESPONSE | action,
            error: error.clone(),
            data: None,
        }))
        .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(1), reader.next())
            .await
            .unwrap();
        match &error {
            Some(err) => assert!(matches!(result, Some(Err(RpcError::Remote(e))) if &e == err)),
            None => assert!(result.is_none()),
        }
        drop(reader);
        // The following event fences the stream frames, including any stray CANCEL.
        client.event(2, Bytes::new()).unwrap();
        assert_eq!(
            next_frame(&mut frames).await,
            Message::Stream {
                id: 1,
                flags: STREAM_RESPONSE | STREAM_DESTROY | (action & STREAM_ERROR),
                error,
                data: None,
            }
        );
        assert!(matches!(
            next_frame(&mut frames).await,
            Message::Request { id: 0, .. }
        ));
    }
}

#[tokio::test]
async fn transport_eof_wakes_pending_reader() {
    let (tx, mut frames) = mpsc::unbounded_channel();
    let (peer, rx) = mpsc::unbounded_channel();
    let client = Rpc::client_from_channels(tx, rx, Options::default());
    let mut reader = client.request_stream(1, Bytes::new()).await.unwrap();
    assert!(matches!(
        next_frame(&mut frames).await,
        Message::Request { .. }
    ));
    drop(peer);
    let result = tokio::time::timeout(Duration::from_secs(1), reader.next())
        .await
        .unwrap();
    assert!(matches!(result, Some(Err(RpcError::Closed))));
    assert!(reader.next().await.is_none());
}

#[tokio::test]
async fn writer_abort_reaches_reader_without_cancelling_opposite_request() {
    let (a_tx, a_rx) = mpsc::unbounded_channel();
    let (b_tx, b_rx) = mpsc::unbounded_channel();
    let (hold, mut held) = mpsc::unbounded_channel();
    let mut a_router = CommandRouter::new();
    a_router.on_request(1, move |req| {
        let hold = hold.clone();
        async move {
            let signal = req.cancel_signal();
            let out = req.create_response_stream().await.unwrap();
            let done = Arc::new(Notify::new());
            hold.send((signal, out, done.clone())).unwrap();
            done.notified().await;
        }
    });
    let mut b_router = CommandRouter::new();
    b_router.on_request(1, |req| async move {
        let out = req.create_response_stream().await.unwrap();
        out.abort(RemoteError::new("write failed")).await.unwrap();
    });
    let a = Rpc::from_channels(a_tx, b_rx, Arc::new(a_router), Options::default());
    let b = Rpc::from_channels(b_tx, a_rx, Arc::new(b_router), Options::default());

    let mut from_a = b.request_stream(1, Bytes::new()).await.unwrap();
    let (signal, out, done) = held.recv().await.unwrap();
    let mut from_b = a.request_stream(1, Bytes::new()).await.unwrap();
    let error = tokio::time::timeout(Duration::from_secs(1), from_b.next())
        .await
        .unwrap();
    assert!(matches!(error, Some(Err(RpcError::Remote(e))) if e.message == "write failed"));
    assert!(
        !signal.is_cancelled(),
        "writer abort cancelled unrelated handler"
    );
    assert!(!out.is_closed(), "writer close destroyed unrelated writer");
    out.finish().await.unwrap();
    done.notify_one();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), from_a.next())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn reader_destroy_does_not_end_opposite_reader() {
    let (tx, mut frames) = mpsc::unbounded_channel();
    let (peer, rx) = mpsc::unbounded_channel();
    let client = Rpc::client_from_channels(tx, rx, Options::default());
    let mut reader = client.request_stream(1, Bytes::new()).await.unwrap();
    assert!(matches!(
        next_frame(&mut frames).await,
        Message::Request { .. }
    ));
    for action in [STREAM_DESTROY, STREAM_DESTROY | STREAM_ERROR, STREAM_END] {
        peer.send(encode_frame(&Message::Stream {
            id: 1,
            flags: STREAM_RESPONSE | action,
            error: (action & STREAM_ERROR != 0).then(|| RemoteError::cancelled("stopped")),
            data: None,
        }))
        .unwrap();
    }
    let result = tokio::time::timeout(Duration::from_secs(1), reader.next())
        .await
        .unwrap();
    assert!(result.is_none(), "reader got opposite destroy: {result:?}");
}

/// `bare-rpc` 1.x (nested in `hrpc` 4.3) has no CANCEL message: it answers type 4 by closing the channel.
#[tokio::test]
async fn ending_a_response_stream_early_sends_only_stream_destroy() {
    let (c2s_tx, mut c2s_rx) = mpsc::unbounded_channel();
    let (_s2c_tx, s2c_rx) = mpsc::unbounded_channel::<Bytes>();
    let client = Rpc::client_from_channels(c2s_tx, s2c_rx, Options::default());

    drop(client.request_stream(1, Bytes::new()).await.unwrap());
    let explicit = client.request_stream(1, Bytes::new()).await.unwrap();
    explicit.cancel(RemoteError::cancelled("reader stopped"));

    let mut splitter = FrameSplitter::new(DEFAULT_MAX_FRAME_SIZE);
    let mut destroyed = Vec::new();
    tokio::time::timeout(Duration::from_secs(1), async {
        while destroyed.len() < 2 {
            let bytes = c2s_rx.recv().await.expect("client channel open");
            for msg in splitter.push(&bytes).unwrap() {
                match msg {
                    Message::Cancel { id, .. } => panic!("CANCEL sent for stream {id}"),
                    Message::Stream { id, flags, .. } if flags & STREAM_DESTROY != 0 => {
                        assert_eq!(flags, STREAM_RESPONSE | STREAM_DESTROY | STREAM_ERROR);
                        destroyed.push(id);
                    }
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("both streams must be destroyed");
    assert_eq!(destroyed, [1, 2]);
}

/// The client gives up before the server handler opens its response stream.
#[tokio::test]
async fn ending_a_stream_before_the_server_opens_it_cancels_the_handler() {
    let (c2s_tx, c2s_rx) = mpsc::unbounded_channel();
    let (s2c_tx, s2c_rx) = mpsc::unbounded_channel();
    let open = Arc::new(Notify::new());
    let opened = Arc::clone(&open);
    let (report_tx, mut report_rx) = mpsc::unbounded_channel();

    let mut router = CommandRouter::new();
    router.on_request(1, |mut req| async move {
        let data = req.into_data();
        let _ = req.reply(data);
    });
    router.on_request(2, move |req| {
        let (opened, report) = (Arc::clone(&opened), report_tx.clone());
        async move {
            opened.notified().await;
            let cancelled = req.is_cancelled();
            let mut out = req.create_response_stream().await.unwrap();
            let write = tokio::time::timeout(
                Duration::from_secs(1),
                out.write(Bytes::from(vec![0; 65_536])),
            );
            let _ = report.send((cancelled, matches!(write.await, Ok(Err(_)))));
        }
    });
    let _server = Rpc::from_channels(s2c_tx, c2s_rx, Arc::new(router), Options::default());
    let client = Rpc::client_from_channels(c2s_tx, s2c_rx, Options::default());

    drop(client.request_stream(2, Bytes::new()).await.unwrap());
    // Frames keep their order: once this has its answer, the server has read the destroy.
    client.request(1, Bytes::new()).await.unwrap();
    open.notify_one();

    let (cancelled, write_refused) = report_rx.recv().await.unwrap();
    assert!(cancelled, "the handler must learn that the client left");
    assert!(write_refused, "a stream that nobody reads must refuse data");
}

/// The open is already on its way when the client drops the stream.
#[tokio::test]
async fn a_late_open_of_a_dropped_stream_is_destroyed_not_accepted() {
    let (c2s_tx, mut c2s_rx) = mpsc::unbounded_channel();
    let (s2c_tx, s2c_rx) = mpsc::unbounded_channel();
    let client = Rpc::client_from_channels(c2s_tx, s2c_rx, Options::default());
    drop(client.request_stream(1, Bytes::new()).await.unwrap());
    let open = Message::Response {
        id: 1,
        stream: STREAM_OPEN,
        error: None,
        data: None,
    };
    s2c_tx.send(encode_frame(&open)).unwrap();

    let mut splitter = FrameSplitter::new(DEFAULT_MAX_FRAME_SIZE);
    let mut destroys = 0;
    tokio::time::timeout(Duration::from_secs(1), async {
        while destroys < 2 {
            for msg in splitter.push(&c2s_rx.recv().await.unwrap()).unwrap() {
                if let Message::Stream { flags, .. } = msg {
                    assert_eq!(
                        flags & STREAM_OPEN,
                        0,
                        "the client accepted a stream it had dropped"
                    );
                    destroys += usize::from(flags & STREAM_DESTROY != 0);
                }
            }
        }
    })
    .await
    .expect("one destroy for the drop and one for the late open");
}

#[tokio::test]
async fn peer_destroy_wakes_request_body_reader() {
    use bare_rpc::STREAM_REQUEST;

    let (tx, mut frames) = mpsc::unbounded_channel();
    let (peer, rx) = mpsc::unbounded_channel();
    let mut router = CommandRouter::new();
    router.on_request(1, |mut req| async move {
        let mut body = req.take_request_stream().unwrap();
        let result = body.next().await;
        let cancelled = matches!(result, Some(Err(RpcError::Cancelled(_))));
        req.reply(Bytes::from(vec![u8::from(cancelled)])).unwrap();
    });
    let _server = Rpc::from_channels(tx, rx, Arc::new(router), Options::default());
    peer.send(encode_frame(&Message::Request {
        id: 1,
        command: 1,
        stream: STREAM_OPEN,
        data: None,
    }))
    .unwrap();
    assert!(matches!(
        next_frame(&mut frames).await,
        Message::Stream { flags, .. } if flags == STREAM_REQUEST | STREAM_OPEN
    ));
    peer.send(encode_frame(&Message::Stream {
        id: 1,
        flags: STREAM_REQUEST | STREAM_DESTROY,
        error: None,
        data: None,
    }))
    .unwrap();
    assert!(matches!(
        next_frame(&mut frames).await,
        Message::Stream { flags, .. } if flags == STREAM_REQUEST | STREAM_DESTROY | STREAM_ERROR
    ));
    assert!(matches!(
        next_frame(&mut frames).await,
        Message::Response { data: Some(bytes), .. } if bytes.as_ref() == [1]
    ));
}

#[tokio::test]
async fn stream_destroy_without_cancel_does_not_deadlock_session() {
    let (c2s_tx, c2s_rx) = mpsc::unbounded_channel();
    let (s2c_tx, mut s2c_rx) = mpsc::unbounded_channel();

    let server_destroyed = Arc::new(Notify::new());
    let server_destroyed_clone = Arc::clone(&server_destroyed);

    let mut router = CommandRouter::new();
    router.on_request(1, |mut req| async move {
        let data = req.into_data();
        let _ = req.reply(data);
    });
    router.on_request(2, move |req| {
        let notified = Arc::clone(&server_destroyed_clone);
        async move {
            let mut out = req.create_response_stream().await.unwrap();
            let _ = out.write(Bytes::from_static(b"chunk-0")).await;
            out.cancelled().await;
            notified.notify_one();
        }
    });

    let _server = Rpc::from_channels(s2c_tx, c2s_rx, Arc::new(router), Options::default());

    // Open streaming request id=1 without using a Rust Rpc client so we can send
    // STREAM_RESPONSE | STREAM_DESTROY | STREAM_ERROR directly (as Kotlin/JS peers do).
    c2s_tx
        .send(encode_frame(&Message::Request {
            id: 1,
            command: 2,
            stream: 0,
            data: Some(Bytes::new()),
        }))
        .unwrap();

    // Wait until the server has opened the response stream and emitted chunk-0.
    let mut splitter = FrameSplitter::new(DEFAULT_MAX_FRAME_SIZE);
    let mut saw_chunk = false;
    tokio::time::timeout(Duration::from_secs(1), async {
        while !saw_chunk {
            let bytes = s2c_rx.recv().await.expect("server channel open");
            for msg in splitter.push(&bytes).unwrap() {
                if let Message::Stream {
                    id: 1,
                    data: Some(d),
                    ..
                } = msg
                    && d == Bytes::from_static(b"chunk-0")
                {
                    saw_chunk = true;
                    break;
                }
            }
        }
    })
    .await
    .expect("server must emit initial stream chunk");

    // Client destroys the response stream directly (no preceding Message::Cancel).
    c2s_tx
        .send(encode_frame(&Message::Stream {
            id: 1,
            flags: STREAM_RESPONSE | STREAM_DESTROY | STREAM_ERROR,
            error: Some(RemoteError::with_code("Cancelled", "CANCELLED", 0)),
            data: None,
        }))
        .unwrap();

    tokio::time::timeout(Duration::from_secs(1), server_destroyed.notified())
        .await
        .expect("server outgoing stream must observe STREAM_DESTROY promptly");

    // Subsequent unary request on the same session must still be processed (no reader deadlock).
    c2s_tx
        .send(encode_frame(&Message::Request {
            id: 2,
            command: 1,
            stream: 0,
            data: Some(Bytes::from_static(b"still-alive")),
        }))
        .unwrap();

    let reply = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let bytes = s2c_rx.recv().await.expect("server channel open");
            for msg in splitter.push(&bytes).unwrap() {
                if let Message::Response {
                    id: 2,
                    data: Some(d),
                    ..
                } = msg
                {
                    return d;
                }
            }
        }
    })
    .await
    .expect("session reader must remain live after STREAM_DESTROY");
    assert_eq!(reply, Bytes::from_static(b"still-alive"));
}

#[tokio::test]
async fn stream_pause_then_destroy_unblocks_writer_and_keeps_session_live() {
    let (c2s_tx, c2s_rx) = mpsc::unbounded_channel();
    let (s2c_tx, mut s2c_rx) = mpsc::unbounded_channel();

    let writer_exited = Arc::new(Notify::new());
    let writer_exited_clone = Arc::clone(&writer_exited);

    let mut router = CommandRouter::new();
    router.on_request(1, |mut req| async move {
        let data = req.into_data();
        let _ = req.reply(data);
    });
    router.on_request(2, move |req| {
        let exited = Arc::clone(&writer_exited_clone);
        async move {
            let mut out = req.create_response_stream().await.unwrap();
            loop {
                if out.write(Bytes::from_static(b"data")).await.is_err() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            exited.notify_one();
        }
    });

    let _server = Rpc::from_channels(s2c_tx, c2s_rx, Arc::new(router), Options::default());

    c2s_tx
        .send(encode_frame(&Message::Request {
            id: 1,
            command: 2,
            stream: 0,
            data: Some(Bytes::new()),
        }))
        .unwrap();

    let mut splitter = FrameSplitter::new(DEFAULT_MAX_FRAME_SIZE);
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let bytes = s2c_rx.recv().await.expect("server channel open");
            for msg in splitter.push(&bytes).unwrap() {
                if matches!(
                    msg,
                    Message::Stream {
                        id: 1,
                        data: Some(_),
                        ..
                    }
                ) {
                    return;
                }
            }
        }
    })
    .await
    .expect("server must start streaming");

    // Pause, then destroy the stream.
    c2s_tx
        .send(encode_frame(&Message::Stream {
            id: 1,
            flags: STREAM_RESPONSE | STREAM_PAUSE,
            error: None,
            data: None,
        }))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    c2s_tx
        .send(encode_frame(&Message::Stream {
            id: 1,
            flags: STREAM_RESPONSE | STREAM_DESTROY | STREAM_ERROR,
            error: Some(RemoteError::with_code("Cancelled", "CANCELLED", 0)),
            data: None,
        }))
        .unwrap();

    tokio::time::timeout(Duration::from_secs(1), writer_exited.notified())
        .await
        .expect("paused writer must exit on STREAM_DESTROY");

    c2s_tx
        .send(encode_frame(&Message::Request {
            id: 2,
            command: 1,
            stream: 0,
            data: Some(Bytes::from_static(b"ok")),
        }))
        .unwrap();

    let reply = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let bytes = s2c_rx.recv().await.expect("server channel open");
            for msg in splitter.push(&bytes).unwrap() {
                if let Message::Response {
                    id: 2,
                    data: Some(d),
                    ..
                } = msg
                {
                    return d;
                }
            }
        }
    })
    .await
    .expect("session must answer subsequent requests after pause+destroy");
    assert_eq!(reply, Bytes::from_static(b"ok"));
}
