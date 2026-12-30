//! When the bridge ends a connection. These need settings of their own, so they always run against a bridge in this
//! process.

use std::net::SocketAddr;
use std::time::Duration;

use event_bridge::config::Config;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

use crate::client::{
    Client, PATIENCE, join_frame, left_frame, member_frame, start, state_frame, unique_topic, websocket_url,
};

async fn start_and_connect(config: Config) -> (Client, SocketAddr) {
    let (address, _app) = start(config).await;
    (Client::connect(websocket_url(address)).await, address)
}

/// Subscribes, and then neither reads messages nor answers pings: the library does both only while it is read from.
async fn unresponsive_subscriber(address: SocketAddr, topic: &str) -> Client {
    let mut client = Client::connect(websocket_url(address)).await;
    client.subscribe(topic).await;
    client
}

#[tokio::test]
async fn drops_clients_that_stop_answering_pings() {
    let quick = Duration::from_millis(100);
    let config = Config { ping_period: quick, response_timeout: 2 * quick, ..Config::default() };
    let (mut responsive, address) = start_and_connect(config).await;
    let mut unresponsive = unresponsive_subscriber(address, "t").await;

    // Reading is what makes the client library answer pings.
    let reading = async {
        sleep(10 * quick).await;
        assert_eq!(unresponsive.closed().await, Some(1011));
    };
    tokio::select! {
        () = reading => {}
        code = responsive.closed() => panic!("dropped a client that answers: {code:?}"),
    }
    responsive.settle().await;
}

#[tokio::test]
async fn drops_members_whose_page_stops_sending_pings() {
    let quick = Duration::from_millis(100);
    let config =
        Config { ping_period: quick, page_timeout: 3 * quick, rejoin_time: Duration::ZERO, ..Config::default() };
    let (mut watcher, address) = start_and_connect(config).await;
    watcher.join("t", "watcher", "1").await;
    // Only wants to know the time.
    watcher.ping(false).await;
    let mut subscriber = Client::connect(websocket_url(address)).await;
    subscriber.subscribe("t").await;
    subscriber.ping(true).await;
    let [mut frozen, mut active] =
        [Client::connect(websocket_url(address)).await, Client::connect(websocket_url(address)).await];
    for (member, id) in [(&mut frozen, "frozen"), (&mut active, "active")] {
        member.join("t", id, "1").await;
        assert_eq!(watcher.receive().await, member_frame("t", id, "1"));
    }
    assert_eq!(frozen.receive().await, member_frame("t", "active", "1"));
    frozen.ping(true).await;

    // Reading is what makes the client library answer the bridge's pings, so the connection is alive all the time.
    let staying = async {
        loop {
            active.send(r#"{"op":"ping","regular":true}"#).await;
            sleep(quick).await;
        }
    };
    let watching = async {
        let (left, code) = tokio::join!(watcher.receive(), frozen.closed());
        assert_eq!((left, code), (left_frame("t", "frozen"), Some(1011)));
        // As long again, for the others.
        sleep(6 * quick).await;
        watcher.receive_nothing().await;
    };
    tokio::select! {
        () = watching => {}
        () = staying => {}
    }
    subscriber.settle().await;
}

#[tokio::test]
async fn drops_clients_that_fall_behind_but_keeps_the_others() {
    let config = Config { response_timeout: Duration::from_millis(500), ..Config::default() };
    let (mut publisher, address) = start_and_connect(config).await;
    let topic = "t";
    let mut stuck = unresponsive_subscriber(address, topic).await;
    let mut fast = Client::connect(websocket_url(address)).await;
    fast.subscribe(topic).await;

    // Enough to fill the kernel's socket buffers and then the backlog.
    let data = format!(r#""{}""#, "x".repeat(16 * 1024));
    for expected in 1..=3000 {
        publisher.publish(topic, &data).await;
        assert_eq!(fast.receive_seq().await, expected);
    }
    // The timeout, and the second that the bridge then waits for an answer to its close. By now it has hung up, and the
    // close is lost with the rest. Without the timeout it would still be there, and say 1013 once we read on.
    sleep(Duration::from_secs(2)).await;
    assert_eq!(stuck.closed().await, None);
}

#[tokio::test]
async fn tells_a_client_that_fell_behind_to_try_again() {
    let (mut publisher, address) = start_and_connect(Config::default()).await;
    let topic = unique_topic("slow");
    let mut slow = Client::connect(websocket_url(address)).await;
    slow.subscribe(&topic).await;

    // It reads again after a while, as a phone does that was away, and finds the reason.
    let data = format!(r#""{}""#, "x".repeat(16 * 1024));
    for _ in 0..3000 {
        publisher.publish(&topic, &data).await;
    }
    publisher.settle().await;
    assert_eq!(slow.closed().await, Some(1013));
}

#[tokio::test]
async fn closes_on_messages_over_the_configured_size() {
    let config = Config { max_message_bytes: 100.try_into().unwrap(), ..Config::default() };
    let (mut client, _address) = start_and_connect(config).await;
    client.send(format!("{:100}", "?")).await;
    assert_eq!(client.receive().await, r#"{"op":"error","message":"Malformed message"}"#);
    client.send(format!("{:101}", "?")).await;
    assert_eq!(client.closed().await, Some(1009));
}

#[tokio::test]
async fn does_not_reset_the_connection_while_a_message_is_still_arriving() {
    let (mut client, _address) = start_and_connect(Config::default()).await;
    let socket = client.stream();
    // The start of a text frame of 1 GiB, more than the bridge reads before it refuses.
    socket.write_all(&[0x81, 0x80 | 127, 0, 0, 0, 0, 0x40, 0, 0, 0, 0, 0, 0, 0]).await.unwrap();
    socket.write_all(&vec![0; 256 * 1024]).await.unwrap();

    // A reset would end this at once, and take the close code with it.
    let mut received = Vec::new();
    let reading = timeout(Duration::from_millis(300), socket.read_to_end(&mut received)).await;
    assert!(reading.is_err(), "{reading:?}");
    let close_code = 1009_u16.to_be_bytes();
    assert!(received.windows(2).any(|bytes| bytes == close_code), "no close frame");
}

#[tokio::test]
async fn limits_the_topics_of_one_connection() {
    let (mut client, _address) = start_and_connect(Config::default()).await;
    for i in 0..100 {
        client.subscribe(&format!("t{i}")).await;
    }
    client.subscribe("t0").await;
    client.send(r#"{"op":"subscribe","topic":"one more"}"#).await;
    assert_eq!(client.receive().await, r#"{"op":"error","message":"Too many topics"}"#);
    client.unsubscribe("t0").await;
    client.subscribe("one more").await;
}

#[tokio::test]
async fn says_goodbye_at_shutdown_without_waiting_for_the_unresponsive() {
    let (address, app) = start(Config::default()).await;
    let mut client = Client::connect(websocket_url(address)).await;
    let _unresponsive = unresponsive_subscriber(address, "t").await;
    client.settle().await;
    app.stop.cancel();
    assert_eq!(client.closed().await, Some(1001));

    let refused = async {
        while TcpStream::connect(address).await.is_ok() {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(PATIENCE, refused).await.expect("still accepting connections");
}

#[tokio::test]
async fn health_counts_connections_topics_and_states() {
    let (mut client, address) = start_and_connect(Config { commit: "abc".into(), ..Config::default() }).await;
    client.subscribe("t").await;
    client.send(state_frame("elsewhere", "1")).await;
    client.settle().await;
    let answer = reqwest::get(format!("http://{address}/health")).await.unwrap();
    assert_eq!(answer.status(), 200);
    let version = env!("CARGO_PKG_VERSION");
    let expected = format!(
        r#"{{"status":"ok","version":"{version}","commit":"abc","connections":1,"topics":1,"states":1,"saving":false}}"#
    );
    assert_eq!(answer.text().await.unwrap(), expected);
}

#[tokio::test]
async fn a_member_who_reloads_the_page_never_leaves() {
    let config = Config { rejoin_time: Duration::from_millis(500), ..Config::default() };
    let (mut other, address) = start_and_connect(config).await;
    let mut reloading = Client::connect(websocket_url(address)).await;
    reloading.join("t", "ada", "1").await;
    other.join("t", "other", "1").await;

    reloading.close().await;
    let mut reloaded = Client::connect(websocket_url(address)).await;
    reloaded.send(join_frame("t", "ada", "1")).await;
    // Still first in the list.
    let members = r#"[{"id":"ada","info":1},{"id":"other","info":1}]"#;
    assert_eq!(reloaded.receive().await, format!(r#"{{"op":"room","topic":"t","state":null,"members":{members}}}"#));
    sleep(Duration::from_millis(700)).await;
    other.receive_nothing().await;

    // Without a goodbye, as when the network is gone.
    drop(reloaded);
    other.receive_nothing().await;
    assert_eq!(other.receive().await, left_frame("t", "ada"));
}

#[tokio::test]
async fn a_shutdown_does_not_look_as_if_everyone_left() {
    let config = Config { rejoin_time: Duration::ZERO, ..Config::default() };
    let (address, app) = start(config).await;
    let mut members = Vec::new();
    for n in 0..20 {
        let mut member = Client::connect(websocket_url(address)).await;
        member.join("t", &n.to_string(), "1").await;
        members.push(member);
    }
    app.stop.cancel();
    for (n, member) in members.iter_mut().enumerate() {
        for _ in n + 1..20 {
            assert!(member.receive().await.starts_with(r#"{"op":"member""#));
        }
        assert_eq!(member.closed().await, Some(1001));
    }
}
