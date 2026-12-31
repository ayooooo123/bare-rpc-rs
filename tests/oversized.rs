//! A message over the frame limit fails alone; only a stream that cannot be read further ends the session.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bare_rpc::{
    Bytes, CommandRouter, DEFAULT_MAX_FRAME_SIZE, FrameSplitter, Message, Options, RemoteError,
    Rpc, RpcError, STREAM_DATA, STREAM_REQUEST, TYPE_REQUEST, encode_frame,
};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::timeout;

const LIMIT: usize = 128;

fn small() -> Options {
    Options {
        max_frame_size: LIMIT,
        ..Options::default()
    }
}

/// A session whose peer is raw bytes. `seen` lists the first byte of each event that ran.
struct Raw {
    rpc: Rpc,
    to: UnboundedSender<Bytes>,
    from: UnboundedReceiver<Bytes>,
    seen: Arc<Mutex<Vec<u8>>>,
}

fn raw() -> Raw {
    let (to, rx) = unbounded_channel();
    let (tx, from) = unbounded_channel();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut router = CommandRouter::new();
    router.on_request(1, |req| async move {
        let _ = req.reply(Bytes::from_static(b"ok"));
    });
    let log = Arc::clone(&seen);
    router.on_event(2, move |event| {
        log.lock().unwrap().push(event.data[0]);
        async {}
    });
    let rpc = Rpc::from_channels(tx, rx, Arc::new(router), small());
    Raw {
        rpc,
        to,
        from,
        seen,
    }
}

impl Raw {
    async fn next(&mut self) -> Message {
        let frame = timeout(Duration::from_secs(5), self.from.recv())
            .await
            .expect("an answer in 5 seconds")
            .expect("an open session");
        FrameSplitter::new(DEFAULT_MAX_FRAME_SIZE)
            .push(&frame)
            .unwrap()
            .remove(0)
    }

    async fn wait_closed(&self) {
        timeout(Duration::from_secs(5), async {
            while !self.rpc.is_closed() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the session closes");
    }

    /// Waits until one event ran. A later one, started after it, would run in the same pass.
    async fn events(&self) -> Vec<u8> {
        let _ = timeout(Duration::from_secs(5), async {
            while self.seen.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        self.seen.lock().unwrap().clone()
    }
}

/// A frame of `size` bytes in all that starts with `head`: its type and its id.
fn frame(size: usize, head: &[u8]) -> Bytes {
    let mut out = vec![0; size];
    out[..4].copy_from_slice(&u32::try_from(size - 4).unwrap().to_le_bytes());
    out[4..4 + head.len()].copy_from_slice(head);
    out.into()
}

fn request(id: u64, command: u64, data: &[u8]) -> Bytes {
    encode_frame(&Message::Request {
        id,
        command,
        stream: 0,
        data: Some(Bytes::copy_from_slice(data)),
    })
}

fn answer(id: u64, error: Option<RemoteError>) -> Message {
    let data = error.is_none().then(|| Bytes::from_static(b"ok"));
    Message::Response {
        id,
        stream: 0,
        error,
        data,
    }
}

fn too_large(size: usize) -> RemoteError {
    RemoteError::with_code(
        format!("Message too large: {size} bytes"),
        "MESSAGE_TOO_LARGE",
        0,
    )
}

#[tokio::test]
async fn an_oversized_request_is_refused_and_the_next_one_runs() {
    let big = request(300, 1, &[7; 500]);
    let bytes = [&big[..], &request(301, 1, b"x")[..]].concat();
    for step in [1, 3, 14, 200, bytes.len()] {
        let mut s = raw();
        for part in bytes.chunks(step) {
            s.to.send(Bytes::copy_from_slice(part)).unwrap();
        }
        assert_eq!(s.next().await, answer(300, Some(too_large(big.len()))));
        assert_eq!(s.next().await, answer(301, None), "chunks of {step}");
        assert!(!s.rpc.is_closed());
    }
}

#[tokio::test]
async fn the_refusal_does_not_wait_for_the_rest_of_the_request() {
    let mut s = raw();
    let big = request(1, 1, &[7; 500]);
    s.to.send(big.slice(..22)).unwrap();
    assert_eq!(s.next().await, answer(1, Some(too_large(big.len()))));
}

#[tokio::test]
async fn an_oversized_request_with_a_wide_type_and_id_is_refused() {
    let mut head = vec![0xff];
    head.extend(TYPE_REQUEST.to_le_bytes());
    head.push(0xff);
    head.extend(5u64.to_le_bytes());
    let big = frame(500, &head);
    let bytes = [&big[..], &request(6, 1, b"x")[..]].concat();
    for step in [1, 14, bytes.len()] {
        let mut s = raw();
        for part in bytes.chunks(step) {
            s.to.send(Bytes::copy_from_slice(part)).unwrap();
        }
        assert_eq!(s.next().await, answer(5, Some(too_large(500))));
        assert_eq!(s.next().await, answer(6, None), "chunks of {step}");
    }
}

#[tokio::test]
async fn the_limit_itself_is_allowed() {
    let mut s = raw();
    let fits = (0..LIMIT)
        .map(|n| request(1, 1, &vec![7; n]))
        .find(|frame| frame.len() == LIMIT)
        .unwrap();
    s.to.send(fits).unwrap();
    assert_eq!(s.next().await, answer(1, None));
}

#[tokio::test]
async fn an_oversized_event_is_dropped_without_an_answer() {
    let mut s = raw();
    let bytes = [&request(0, 2, &[7; 500])[..], &request(1, 1, b"x")[..]].concat();
    s.to.send(bytes.into()).unwrap();
    assert_eq!(s.next().await, answer(1, None));
    assert!(s.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn oversized_requests_in_a_row_are_each_refused_up_to_the_drop_limit() {
    let mut s = raw();
    // The first is shorter than what follows it, the second longer: both ways to drop a frame.
    let request_type = TYPE_REQUEST as u8;
    let first = frame(LIMIT + 1, &[request_type, 1]);
    let second = frame(LIMIT * 16, &[request_type, 2]);
    let bytes = [&first[..], &second, &request(3, 1, b"x")[..]].concat();
    s.to.send(bytes.into()).unwrap();
    assert_eq!(s.next().await, answer(1, Some(too_large(LIMIT + 1))));
    assert_eq!(s.next().await, answer(2, Some(too_large(LIMIT * 16))));
    assert_eq!(s.next().await, answer(3, None));
}

#[tokio::test]
async fn a_fatal_frame_keeps_what_came_before_it_and_stops_what_comes_after() {
    let request_type = TYPE_REQUEST as u8;
    let mut bad_id = vec![request_type, 0xff];
    bad_id.extend((1u64 << 53).to_le_bytes());
    let cancel = encode_frame(&Message::Cancel {
        id: 1,
        error: RemoteError::new("x".repeat(500)),
    });
    let stream = encode_frame(&Message::Stream {
        id: 1,
        flags: STREAM_REQUEST | STREAM_DATA,
        error: None,
        data: Some(Bytes::from(vec![7; 500])),
    });
    let cases = [
        ("id 2^53", frame(504, &bad_id)),
        ("oversized unknown type", frame(504, &[9, 1])),
        ("oversized stream piece", stream),
        ("oversized cancel", cancel),
        (
            "small unknown type",
            Bytes::from_static(&[2, 0, 0, 0, 9, 1]),
        ),
        ("over 16 times", frame(LIMIT * 16 + 1, &[request_type, 1])),
    ];
    for (name, fatal) in cases {
        let s = raw();
        let bytes = [&request(0, 2, b"a")[..], &fatal, &request(0, 2, b"b")[..]].concat();
        s.to.send(bytes.into()).unwrap();
        s.wait_closed().await;
        assert_eq!(s.events().await, b"a", "{name}");
    }
}

#[tokio::test]
async fn an_oversized_response_fails_only_its_own_call() {
    // Three calls wait at once; the peer answers the first and the stream with too much.
    let mut s = raw();
    let mut calls = Vec::new();
    for id in 1..=2 {
        let rpc = s.rpc.clone();
        calls.push(tokio::spawn(
            async move { rpc.request(1, Bytes::new()).await },
        ));
        assert_eq!(s.next().await.id(), id);
    }
    let mut stream = s.rpc.request_stream(1, Bytes::new()).await.unwrap();
    assert_eq!(s.next().await.id(), 3);
    let reply = |id, len| {
        encode_frame(&Message::Response {
            id,
            stream: 0,
            error: None,
            data: Some(vec![7; len].into()),
        })
    };
    for bytes in [reply(1, 500), reply(3, 500), reply(2, 1)] {
        s.to.send(bytes).unwrap();
    }
    let wait = Duration::from_secs(5);
    let second = timeout(wait, calls.remove(1)).await.expect("an answer");
    assert_eq!(second.unwrap().unwrap(), &[7][..]);
    let first = timeout(wait, calls.remove(0)).await.expect("an answer");
    assert!(matches!(
        first.unwrap(),
        Err(RpcError::FrameTooLarge { limit: LIMIT, .. })
    ));
    assert!(matches!(
        timeout(wait, stream.next()).await.expect("an end"),
        Some(Err(RpcError::FrameTooLarge { limit: LIMIT, .. }))
    ));
}

#[tokio::test]
async fn the_default_limit_refuses_one_request_and_keeps_the_session() {
    let (c2s, server_rx) = unbounded_channel();
    let (s2c, client_rx) = unbounded_channel();
    let mut router = CommandRouter::new();
    router.on_request(1, |req| async move {
        let _ = req.reply(Bytes::from_static(b"ok"));
    });
    let _server = Rpc::from_channels(s2c, server_rx, Arc::new(router), Options::default());
    let client = Rpc::client_from_channels(c2s, client_rx, Options::default());
    let call = |len| {
        timeout(
            Duration::from_secs(5),
            client.request(1, vec![7; len].into()),
        )
    };
    match call(DEFAULT_MAX_FRAME_SIZE).await.expect("an answer") {
        Err(RpcError::Remote(err)) => assert_eq!(err.code, "MESSAGE_TOO_LARGE"),
        other => panic!("{other:?}"),
    }
    assert_eq!(call(1).await.expect("an answer").unwrap(), &b"ok"[..]);
}
