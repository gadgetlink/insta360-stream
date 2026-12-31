//! End-to-end tests of the client against the fake camera in `common/`.

mod common;

use std::time::{Duration, Instant};

use common::{Behavior, FakeCamera, STREAM_OTHER, VIDEO_SPS};
use insta360_stream::client::{Camera, Config, Error, StreamPacket};
use insta360_stream::messages::StartLiveStream;
use insta360_stream::protocol::{STREAM_VIDEO, cmd, code};
use tokio::sync::mpsc;
use tokio::time::timeout;

/// Short timeouts so failing tests fail fast.
fn test_config() -> Config {
    Config {
        connect_timeout: Duration::from_secs(2),
        request_timeout: Duration::from_secs(2),
        stream_poll_interval: Duration::from_millis(50),
        ..Config::default()
    }
}

async fn connect(fake: &FakeCamera) -> (Camera, mpsc::Receiver<StreamPacket>) {
    let (cam, stream, _notifications) = Camera::connect(fake.addr, test_config())
        .await
        .expect("connect");
    (cam, stream)
}

async fn next_packet(stream: &mut mpsc::Receiver<StreamPacket>) -> Option<StreamPacket> {
    timeout(Duration::from_secs(5), stream.recv())
        .await
        .expect("no stream packet in time")
}

#[tokio::test]
async fn start_live_stream_delivers_video() {
    let mut fake = common::spawn(Behavior::default()).await;
    let (cam, mut stream) = connect(&fake).await;

    let params = StartLiveStream::default();
    cam.start_live_stream(Some(&params)).await.unwrap();

    // The client queries the status before starting, like the app does.
    fake.expect_command(cmd::GET_CURRENT_CAPTURE_STATUS).await;
    let start = fake.expect_command(cmd::START_LIVE_STREAM).await;
    assert_eq!(&start.body[..], &params.encode()[..]);

    let first = next_packet(&mut stream).await.unwrap();
    assert_eq!(first.subtype, STREAM_VIDEO);
    assert_eq!(&first.data[..], VIDEO_SPS);
    let second = next_packet(&mut stream).await.unwrap();
    assert_eq!(second.subtype, STREAM_OTHER);
}

#[tokio::test]
async fn empty_start_sends_no_body() {
    let mut fake = common::spawn(Behavior::default()).await;
    let (cam, _stream) = connect(&fake).await;

    cam.start_live_stream(None).await.unwrap();
    let start = fake.expect_command(cmd::START_LIVE_STREAM).await;
    assert!(start.body.is_empty());
}

#[tokio::test]
async fn stream_is_kept_alive_with_increasing_seq() {
    let mut fake = common::spawn(Behavior::default()).await;
    let (cam, _stream) = connect(&fake).await;

    cam.start_live_stream(None).await.unwrap();
    let start = fake.expect_command(cmd::START_LIVE_STREAM).await;

    // While streaming, status polls must keep coming, each with a new seq.
    let mut last = start.seq;
    for _ in 0..3 {
        let poll = fake.expect_command(cmd::GET_CURRENT_CAPTURE_STATUS).await;
        assert!(
            poll.seq > last,
            "seq must increase: {} after {last}",
            poll.seq
        );
        last = poll.seq;
    }
}

#[tokio::test]
async fn stop_live_stream_sends_stop_command() {
    let mut fake = common::spawn(Behavior::default()).await;
    let (cam, _stream) = connect(&fake).await;

    cam.start_live_stream(None).await.unwrap();
    cam.stop_live_stream().await.unwrap();
    fake.expect_command(cmd::STOP_LIVE_STREAM).await;
}

#[tokio::test]
async fn rejected_start_is_an_error() {
    let fake = common::spawn(Behavior {
        start_code: code::ERROR,
        ..Default::default()
    })
    .await;
    let (cam, _stream) = connect(&fake).await;

    let err = cam.start_live_stream(None).await.unwrap_err();
    assert!(
        matches!(
            err,
            Error::Rejected {
                cmd: cmd::START_LIVE_STREAM,
                code: code::ERROR,
                ..
            }
        ),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn rejected_start_sends_no_stop() {
    let mut fake = common::spawn(Behavior {
        start_code: code::ERROR,
        ..Default::default()
    })
    .await;
    let (cam, _stream) = connect(&fake).await;

    cam.start_live_stream(None).await.unwrap_err();

    // Once this is answered, the camera has received everything before it.
    cam.request(cmd::GET_CURRENT_CAPTURE_STATUS, Vec::new())
        .await
        .unwrap();
    while let Ok(command) = fake.commands.try_recv() {
        assert_ne!(command.code, cmd::STOP_LIVE_STREAM);
    }
}

#[tokio::test]
async fn unanswered_start_is_stopped() {
    // The client takes this code for a notification, not for the response.
    let mut fake = common::spawn(Behavior {
        start_code: code::NOTIFY_CAPTURE_STATUS,
        ..Default::default()
    })
    .await;
    let (cam, _stream) = connect(&fake).await;

    let err = cam.start_live_stream(None).await.unwrap_err();
    drop(cam);

    assert!(
        matches!(err, Error::Timeout(_)),
        "unexpected error: {err:?}"
    );
    fake.expect_command(cmd::STOP_LIVE_STREAM).await;
}

#[tokio::test]
async fn unanswered_start_does_not_wait_for_two_timeouts() {
    let fake = common::spawn(Behavior {
        start_code: code::NOTIFY_CAPTURE_STATUS,
        silent_after_start: true,
        ..Default::default()
    })
    .await;
    let (cam, _stream) = connect(&fake).await;

    let started = Instant::now();
    let err = cam.start_live_stream(None).await.unwrap_err();

    assert!(
        matches!(err, Error::Timeout(_)),
        "unexpected error: {err:?}"
    );
    assert!(started.elapsed() < 2 * test_config().request_timeout);
}

#[tokio::test]
async fn notification_with_pending_seq_is_not_a_response() {
    let mut fake = common::spawn(Behavior {
        notify_before_start_reply: Some(code::NOTIFY_CAPTURE_STATUS),
        ..Default::default()
    })
    .await;
    let (cam, _stream, mut notifications) =
        Camera::connect(fake.addr, test_config()).await.unwrap();

    // The notification arrives first, but only the 200 OK is the response.
    cam.start_live_stream(None).await.unwrap();

    let start = fake.expect_command(cmd::START_LIVE_STREAM).await;
    let n = timeout(Duration::from_secs(5), notifications.recv())
        .await
        .expect("no notification in time")
        .unwrap();
    assert_eq!((n.code, n.seq), (code::NOTIFY_CAPTURE_STATUS, start.seq));
}

#[tokio::test]
async fn stream_ends_when_camera_disconnects() {
    let fake = common::spawn(Behavior {
        video_packets: 2,
        close_after_video: true,
        ..Default::default()
    })
    .await;
    let (cam, mut stream) = connect(&fake).await;
    cam.start_live_stream(None).await.unwrap();

    let mut count = 0;
    while next_packet(&mut stream).await.is_some() {
        count += 1;
    }
    assert_eq!(count, 4, "2 video + 2 other packets, then end of stream");
}

#[tokio::test]
async fn missing_sync_reply_times_out() {
    let fake = common::spawn(Behavior {
        reply_sync: false,
        ..Default::default()
    })
    .await;
    let config = Config {
        connect_timeout: Duration::from_millis(300),
        ..test_config()
    };

    match Camera::connect(fake.addr, config).await {
        Err(Error::Timeout(_)) => {}
        Err(e) => panic!("expected timeout, got {e:?}"),
        Ok(_) => panic!("expected timeout, got a connection"),
    }
}

#[tokio::test]
async fn connect_to_closed_port_fails() {
    // Bind and drop a listener to get a port that is very likely closed.
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    assert!(Camera::connect(addr, test_config()).await.is_err());
}
