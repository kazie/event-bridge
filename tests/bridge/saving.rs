//! What a restart leaves of the topics' states.

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use event_bridge::config::Config;
use event_bridge::store;
use serde_json::Value;
use tokio::time::sleep;

use crate::client::{Client, start_to_stop, state_frame, websocket_url};

/// A folder of its own for each test, empty at first.
fn folder(name: &str) -> PathBuf {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _: Result<_, _> = fs::remove_dir_all(&folder);
    fs::create_dir_all(&folder).unwrap();
    folder
}

/// Runs a bridge for as long as `play` takes, and returns what that does.
async fn with_bridge<T>(file: &Path, play: impl AsyncFnOnce(&mut Client, String) -> T) -> T {
    let config = Config { state_file: Some(file.to_owned()), ..Config::default() };
    let (address, app, serving) = start_to_stop(config).await;
    let mut client = Client::connect(websocket_url(address)).await;
    let result = play(&mut client, format!("http://{address}/health")).await;
    app.stop.cancel();
    serving.await.unwrap().unwrap();
    result
}

async fn state_of(client: &mut Client, topic: &str) -> Value {
    let room: Value = serde_json::from_str(&client.join(topic, "ada", "1").await).unwrap();
    room["state"].clone()
}

async fn health(url: String) -> Value {
    serde_json::from_str(&reqwest::get(url).await.unwrap().text().await.unwrap()).unwrap()
}

#[tokio::test]
async fn a_game_goes_on_after_a_restart() {
    let file = folder("restart").join("state.redb");
    with_bridge(&file, async |client, _| {
        client.send(state_frame("game/A", r#"{"round": 1}"#)).await;
        client.send(state_frame("game/B", "1")).await;
        client.settle().await;
        // Some are saved by now, and the rest at the end.
        sleep(Duration::from_millis(1500)).await;
        client.send(state_frame("game/A", r#"{"round": 2}"#)).await;
        client.send(state_frame("game/B", "null")).await;
        client.settle().await;
    })
    .await;

    let saved = store::read(&file).unwrap();
    assert_eq!(saved.len(), 1);
    assert_eq!((&*saved[0].topic, &*saved[0].data), ("game/A", r#"{"round": 2}"#));

    with_bridge(&file, async |client, url| {
        let health = health(url).await;
        assert_eq!((&health["states"], &health["saving"]), (&1.into(), &true.into()));
        assert_eq!(state_of(client, "game/A").await["round"], 2);
        assert_eq!(state_of(client, "game/B").await, Value::Null);
        // The numbers start over, as they always did.
        client.publish("game/A", "1").await;
        assert_eq!(client.receive_seq().await, 1);
    })
    .await;
}

#[tokio::test]
async fn the_states_can_be_read_while_the_bridge_runs() {
    let file = folder("reading").join("state.redb");
    let run = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_event-bridge"))
            .args(["--state-file", file.to_str().unwrap(), "states"])
            .args(args)
            .output()
            .unwrap();
        (output.status.success(), String::from_utf8(output.stdout).unwrap())
    };
    with_bridge(&file, async |client, _| {
        assert_eq!(run(&[]), (true, String::new()));
        client.send(state_frame("game/A", "[1, 2]")).await;
        client.settle().await;
        sleep(Duration::from_millis(1500)).await;
        assert_eq!(run(&[]), (true, "  0 h  0 min         6 bytes  \"game/A\"\n".to_owned()));
        assert_eq!(run(&["game/A"]), (true, "[1, 2]\n".to_owned()));
        assert_eq!(run(&["game/B"]), (false, String::new()));
        // It doesn't get in the way of saving.
        client.send(state_frame("game/A", "3")).await;
        client.settle().await;
        sleep(Duration::from_millis(1500)).await;
        assert_eq!(run(&["game/A"]), (true, "3\n".to_owned()));
    })
    .await;
}

#[tokio::test]
async fn games_go_on_when_the_file_cannot_be_used() {
    let folder = folder("unusable");
    let damaged = folder.join("damaged.redb");
    fs::write(&damaged, "not a database, but longer than its header would be. ".repeat(1000)).unwrap();
    for file in [folder.join("missing/state.redb"), damaged] {
        with_bridge(&file, async |client, url| {
            assert_eq!(health(url).await["saving"], false);
            client.send(state_frame("t", "1")).await;
            assert_eq!(state_of(client, "t").await, 1);
        })
        .await;
    }
}

#[tokio::test]
async fn saves_after_all_once_the_file_can_be_used() {
    let file = folder("late").join("missing/state.redb");
    with_bridge(&file, async |client, _| {
        client.send(state_frame("t", "1")).await;
        client.settle().await;
        // The changes of this time are no longer listed anywhere.
        sleep(Duration::from_millis(1500)).await;
        fs::create_dir(file.parent().unwrap()).unwrap();
    })
    .await;
    assert_eq!(store::read(&file).unwrap().len(), 1);
}

#[tokio::test]
async fn a_file_damaged_in_the_middle_does_not_stop_the_bridge() {
    let file = folder("damaged").join("state.redb");
    with_bridge(&file, async |client, _| {
        for n in 0..50 {
            client.send(state_frame(&format!("t{n}"), &format!(r#""{}""#, "x".repeat(2000)))).await;
        }
        client.settle().await;
    })
    .await;
    let mut bytes = fs::read(&file).unwrap();
    let middle = bytes.windows(100).position(|window| window == [b'x'; 100]).unwrap();
    bytes[middle..middle + 50].fill(b'?');
    fs::write(&file, bytes).unwrap();
    with_bridge(&file, async |client, _| {
        client.send(state_frame("t", "1")).await;
        assert_eq!(state_of(client, "t").await, 1);
    })
    .await;
}
