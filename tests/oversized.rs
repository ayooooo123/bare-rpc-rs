//! A message over the frame limit fails alone; only a stream that cannot be read further ends the session.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bare_rpc::{
    Bytes, CommandRouter, DEFAULT_MAX_FRAME_SIZE, FrameSplitter, Message, Options, RemoteError,
    Rpc, RpcError, STREAM_DATA, STREAM_REQUEST, encode_frame,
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
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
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
    s.to.send(big.slice(..14)).unwrap();
    assert_eq!(s.next().await, answer(1, Some(too_large(big.len()))));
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
async fn a_fatal_frame_keeps_what_came_before_it_and_stops_what_comes_after() {
    // A request over the limit whose id is 2^53.
    let mut bad_id = vec![0; 504];
    bad_id[..4].copy_from_slice(&500u32.to_le_bytes());
    bad_id[4..6].copy_from_slice(&[1, 0xff]);
    bad_id[6..14].copy_from_slice(&(1u64 << 53).to_le_bytes());
    let mut unknown = bad_id.clone();
    unknown[4] = 9;
    let stream = encode_frame(&Message::Stream {
        id: 1,
        flags: STREAM_REQUEST | STREAM_DATA,
        error: None,
        data: Some(Bytes::from(vec![7; 500])),
    });
    let cases = [
        ("id 2^53", Bytes::from(bad_id)),
        ("oversized unknown type", unknown.into()),
        ("oversized stream piece", stream),
        (
            "small unknown type",
            Bytes::from_static(&[2, 0, 0, 0, 9, 1]),
        ),
        ("absurd length", Bytes::from_static(&[0xff; 14])),
    ];
    for (name, fatal) in cases {
        let s = raw();
        let bytes = [&request(0, 2, b"a")[..], &fatal, &request(0, 2, b"b")[..]].concat();
        s.to.send(bytes.into()).unwrap();
        s.wait_closed().await;
        assert_eq!(*s.seen.lock().unwrap(), b"a", "{name}");
    }
}

#[tokio::test]
async fn an_oversized_response_fails_only_its_own_call() {
    let (c2s, server_rx) = unbounded_channel();
    let (s2c, client_rx) = unbounded_channel();
    let mut router = CommandRouter::new();
    router.on_request(1, |req| async move {
        let _ = req.reply(Bytes::from(vec![7; 500]));
    });
    router.on_request(2, |req| async move {
        let _ = req.reply(Bytes::from_static(b"ok"));
    });
    let _server = Rpc::from_channels(s2c, server_rx, Arc::new(router), Options::default());
    let client = Rpc::client_from_channels(c2s, client_rx, small());
    let call = |command| {
        timeout(
            Duration::from_secs(5),
            client.request(command, Bytes::new()),
        )
    };
    assert!(matches!(
        call(1).await.expect("an answer"),
        Err(RpcError::FrameTooLarge { limit: LIMIT, .. })
    ));
    assert_eq!(call(2).await.expect("an answer").unwrap(), &b"ok"[..]);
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

#[test]
fn a_transport_that_ends_inside_a_dropped_frame_is_partial() {
    let mut splitter = FrameSplitter::new(LIMIT);
    let big = request(1, 1, &[7; 500]);
    assert!(splitter.push(&big[..100]).is_err());
    assert!(splitter.has_partial());
}
