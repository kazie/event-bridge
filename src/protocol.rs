//! The wire format: JSON objects with an `op`.

use std::borrow::Cow;
use std::ops::Not;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// For topics and members' ids. Counted in UTF-16 units, as JavaScript's `length` does.
const MAX_NAME_LENGTH: usize = 256;

/// For what a member says about itself. Everyone in the room gets everyone's.
const MAX_INFO_BYTES: usize = 1024;

fn is_name(name: &str) -> bool {
    !name.trim().is_empty() && name.encode_utf16().count() <= MAX_NAME_LENGTH
}

/// The name of a topic. Only valid names exist.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct Topic(Arc<str>);

impl Topic {
    pub fn new(name: &str) -> Result<Self, FrameError> {
        if is_name(name) { Ok(Self(name.into())) } else { Err(FrameError::InvalidTopic) }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Someone in a room, as the others see them.
#[derive(Debug, Clone, Serialize)]
pub struct Member {
    /// Chosen by the client. Connections that give the same id are the same member.
    pub id: Arc<str>,
    pub info: Arc<RawValue>,
}

impl Member {
    fn new(id: &str, info: &RawValue) -> Result<Self, FrameError> {
        if !is_name(id) || info.get().len() > MAX_INFO_BYTES {
            return Err(FrameError::InvalidMember);
        }
        Ok(Self { id: id.into(), info: info.to_owned().into() })
    }
}

/// Why a client's frame was refused, worded as the client is told.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FrameError {
    #[error("Malformed message")]
    Malformed,
    #[error("Invalid topic")]
    InvalidTopic,
    #[error("Too many topics")]
    TooManyTopics,
    #[error("Invalid member")]
    InvalidMember,
    #[error("Too much state")]
    TooMuchState(Topic),
}

/// A frame from a client.
#[derive(Debug)]
pub enum ClientFrame<'a> {
    Subscribe(Topic),
    Unsubscribe(Topic),
    Publish(Publish<'a>),
    /// Subscribes, and lists the client as a member of the topic's room. Again, to change its info.
    Join(Topic, Member),
    Ping {
        /// Whether the client promises to go on with them, so that we may take it for gone when they stop.
        regular: bool,
    },
}

#[derive(Debug)]
pub struct Publish<'a> {
    pub topic: Topic,
    /// The JSON exactly as the publisher wrote it.
    pub data: &'a RawValue,
    /// Whether the publisher gets the message too, when it is subscribed to the topic.
    pub echo: bool,
    /// Whether to keep the message as the topic's state, for those who join later.
    pub state: bool,
}

/// Reads a frame in two steps, first the `op` and then the fields that go with it: serde's tagged enums can't borrow
/// a [`RawValue`].
pub fn parse(text: &str) -> Result<ClientFrame<'_>, FrameError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "lowercase")]
    enum Op {
        Subscribe,
        Unsubscribe,
        Publish,
        Join,
        Ping,
    }

    #[derive(Deserialize)]
    struct Head {
        op: Op,
    }

    #[derive(Deserialize)]
    struct Subscription<'a> {
        #[serde(borrow)]
        topic: Cow<'a, str>,
    }

    #[derive(Deserialize)]
    struct Publication<'a> {
        #[serde(borrow)]
        topic: Cow<'a, str>,
        #[serde(borrow)]
        data: &'a RawValue,
        #[serde(default = "echo_by_default")]
        echo: bool,
        #[serde(default)]
        state: bool,
    }

    #[derive(Deserialize)]
    struct Joining<'a> {
        #[serde(borrow)]
        topic: Cow<'a, str>,
        #[serde(borrow)]
        id: Cow<'a, str>,
        #[serde(borrow, default)]
        info: Option<&'a RawValue>,
    }

    #[derive(Deserialize)]
    struct Pinging {
        #[serde(default)]
        regular: bool,
    }

    // serde would also fill the structs from an array.
    if !text.trim_start().starts_with('{') {
        return Err(FrameError::Malformed);
    }
    match fields::<Head>(text)?.op {
        Op::Subscribe => Ok(ClientFrame::Subscribe(Topic::new(&fields::<Subscription>(text)?.topic)?)),
        Op::Unsubscribe => Ok(ClientFrame::Unsubscribe(Topic::new(&fields::<Subscription>(text)?.topic)?)),
        Op::Publish => {
            let Publication { topic, data, echo, state } = fields(text)?;
            Ok(ClientFrame::Publish(Publish { topic: Topic::new(&topic)?, data, echo, state }))
        }
        Op::Join => {
            let Joining { topic, id, info } = fields(text)?;
            Ok(ClientFrame::Join(Topic::new(&topic)?, Member::new(&id, info.unwrap_or(RawValue::NULL))?))
        }
        Op::Ping => {
            let Pinging { regular } = fields(text)?;
            Ok(ClientFrame::Ping { regular })
        }
    }
}

fn fields<'a, T: Deserialize<'a>>(text: &'a str) -> Result<T, FrameError> {
    serde_json::from_str(text).map_err(|_| FrameError::Malformed)
}

const fn echo_by_default() -> bool {
    true
}

/// A frame from the bridge. Its fields are sent in this order.
#[derive(Debug, Serialize)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum ServerFrame<'a> {
    Message {
        topic: &'a Topic,
        seq: u64,
        data: &'a RawValue,
        /// Left out of ordinary messages.
        #[serde(skip_serializing_if = "Not::not")]
        state: bool,
    },
    /// The answer to a join: how things are. What comes after it says what changed.
    Room {
        topic: &'a Topic,
        state: Option<&'a RawValue>,
        /// In the order they joined.
        members: &'a [Member],
    },
    /// Someone joined, or changed their info.
    Member {
        topic: &'a Topic,
        id: &'a str,
        info: &'a RawValue,
    },
    Left {
        topic: &'a Topic,
        id: &'a str,
    },
    /// `time` is the bridge's clock, in milliseconds since 1970.
    Pong {
        time: u64,
    },
    /// The answer to an HTTP publish.
    Published {
        topic: &'a Topic,
        seq: u64,
    },
    Error {
        message: String,
        /// Only where the one who gets it has to know which.
        #[serde(skip_serializing_if = "Option::is_none")]
        topic: Option<Topic>,
    },
}

impl ServerFrame<'_> {
    pub fn encode(&self) -> String {
        serde_json::to_string(self).expect("the frames have only string keys, and their data was valid JSON")
    }
}

impl From<FrameError> for ServerFrame<'_> {
    fn from(error: FrameError) -> Self {
        let message = error.to_string();
        let topic = if let FrameError::TooMuchState(topic) = error { Some(topic) } else { None };
        Self::Error { message, topic }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::{Value, json};

    use super::*;

    fn publish(text: &str) -> Publish<'_> {
        match parse(text) {
            Ok(ClientFrame::Publish(publish)) => publish,
            other => panic!("not a publish: {other:?}"),
        }
    }

    /// The data as subscribers get it.
    fn relayed(data: &str) -> String {
        let frame = format!(r#"{{"op":"publish","topic":"t","data":{data}}}"#);
        let topic = Topic::new("t").unwrap();
        ServerFrame::Message { topic: &topic, seq: 7, data: publish(&frame).data, state: false }.encode()
    }

    #[test]
    fn relays_data_exactly_as_written() {
        for data in [
            r#"{"z":1,"a":2}"#,
            "12345678901234567890.123456789",
            "null",
            r#""half an emoji: \ud83d""#,
            r#"{ "spaced" : [ 1, 2 ] }"#,
        ] {
            assert_eq!(relayed(data), format!(r#"{{"op":"message","topic":"t","seq":7,"data":{data}}}"#));
        }
    }

    #[test]
    fn echoes_unless_told_not_to() {
        assert!(publish(r#"{"op":"publish","topic":"t","data":1}"#).echo);
        assert!(!publish(r#"{"op":"publish","topic":"t","data":1,"echo":false}"#).echo);
    }

    #[test]
    fn reads_fields_in_any_order_and_ignores_unknown_ones() {
        let frame = publish(r#"{"data":{"op":"subscribe"},"extra":[1],"topic":"t\u00e9","op":"publish"}"#);
        assert_eq!(frame.topic, Topic::new("té").unwrap());
        assert_eq!(frame.data.get(), r#"{"op":"subscribe"}"#);
        assert!(matches!(parse(r#"{"op":"subscribe","topic":"t","echo":"?"}"#), Ok(ClientFrame::Subscribe(_))));
    }

    #[test]
    fn refuses_malformed_frames() {
        for frame in [
            "",
            "not json",
            "[]",
            r#"["subscribe"]"#,
            "{}",
            r#"{"op":"shout","topic":"t"}"#,
            r#"{"op":"subscribe"}"#,
            r#"{"op":"subscribe","topic":1}"#,
            r#"{"op":"publish","topic":"t"}"#,
            r#"{"op":"publish","topic":"t","data":nope}"#,
            r#"{"op":"publish","topic":"t","data":{"a":NaN}}"#,
            r#"{"op":"publish","topic":"t","data":1,"echo":null}"#,
            r#"{"op":"publish","topic":"t","data":1,"state":1}"#,
            r#"{"op":"join","topic":"t"}"#,
            r#"{"op":"publish","topic":"t","data":1} trailing"#,
        ] {
            assert_eq!(parse(frame).unwrap_err(), FrameError::Malformed, "{frame}");
        }
    }

    #[test]
    fn topics_are_not_blank_and_at_most_256_utf16_units() {
        assert!(Topic::new(&"x".repeat(256)).is_ok());
        assert!(Topic::new(&"🎉".repeat(128)).is_ok());
        for name in ["", " \t\n", &"x".repeat(257), &"🎉".repeat(129)] {
            assert_eq!(Topic::new(name).unwrap_err(), FrameError::InvalidTopic);
        }
        assert_eq!(parse(r#"{"op":"subscribe","topic":"  "}"#).unwrap_err(), FrameError::InvalidTopic);
    }

    #[test]
    fn members_have_an_id_and_at_most_a_kibibyte_of_info() {
        let join = |id: &str, info: &str| {
            parse(&format!(r#"{{"op":"join","topic":"t","id":"{id}","info":{info}}}"#)).map(|frame| match frame {
                ClientFrame::Join(_, member) => member.info.get().len(),
                other => panic!("not a join: {other:?}"),
            })
        };
        let text = |length: usize| format!(r#""{}""#, "x".repeat(length - 2));
        assert_eq!(join("p", &text(1024)), Ok(1024));
        assert_eq!(join("p", &text(1025)), Err(FrameError::InvalidMember));
        assert_eq!(join(" ", "1"), Err(FrameError::InvalidMember));
        assert!(matches!(
            parse(r#"{"op":"join","topic":"t","id":"p"}"#),
            Ok(ClientFrame::Join(_, member)) if member.info.get() == "null"
        ));
    }

    #[test]
    fn errors_name_the_reason() {
        let frame = ServerFrame::from(FrameError::InvalidTopic).encode();
        assert_eq!(frame, r#"{"op":"error","message":"Invalid topic"}"#);
        let frame = ServerFrame::from(FrameError::TooMuchState(Topic::new("t").unwrap())).encode();
        assert_eq!(frame, r#"{"op":"error","message":"Too much state","topic":"t"}"#);
    }

    fn any_json() -> impl Strategy<Value = Value> {
        let leaf = prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::from),
            any::<i64>().prop_map(Value::from),
            any::<String>().prop_map(Value::from),
        ];
        leaf.prop_recursive(4, 32, 8, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..8).prop_map(Value::from),
                prop::collection::btree_map(any::<String>(), inner, 0..8)
                    .prop_map(|map| Value::Object(map.into_iter().collect())),
            ]
        })
    }

    proptest! {
        #[test]
        fn subscribers_get_the_data_that_was_published(data in any_json(), name in "\\PC{0,20}[a-z/]\\PC{0,20}") {
            let frame = json!({ "op": "publish", "topic": name, "data": data }).to_string();
            let Publish { topic, data: raw, .. } = publish(&frame);
            let sent = ServerFrame::Message { topic: &topic, seq: 1, data: raw, state: false }.encode();
            let received: Value = serde_json::from_str(&sent).unwrap();
            prop_assert_eq!(received, json!({ "op": "message", "topic": name, "seq": 1, "data": data }));
        }

        #[test]
        fn no_text_panics(text in any::<String>(), tail in "[\\[\\]{}:,\"a-z0-9\\\\]{0,40}") {
            let _: Result<_, _> = parse(&text);
            let _: Result<_, _> = parse(&format!(r#"{{"op":"publish","topic":"t","data":{tail}"#));
        }
    }
}
