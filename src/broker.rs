//! The topics: their numbering, and a tokio broadcast channel each to reach the subscribers.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use axum::extract::ws::Utf8Bytes;
use serde_json::value::RawValue;
use tokio::sync::broadcast;
use tokio::task;

use crate::protocol::{FrameError, ServerFrame, Topic};

/// How many messages a subscriber may fall behind before its receiver reports that it lagged.
const BACKLOG: usize = 1024;

/// How many topics can have subscribers at the same time. Their channels take up to some 350 MB, used or not, so without
/// a limit anyone could fill the memory by subscribing to made-up topics. Beyond it, the games being played go on, but new
/// ones can't start.
const MAX_ACTIVE_TOPICS: usize = 5_000;

/// How many topics keep their numbering. Far more than there are rooms in use, but without a limit anyone could fill the
/// memory by publishing to made-up topics. Beyond it, those without subscribers start over from 1.
const MAX_NUMBERED_TOPICS: usize = 100_000;

/// A published message on its way to the subscribers.
#[derive(Debug, Clone)]
pub struct Delivery {
    /// The encoded frame, shared by all subscribers.
    pub text: Utf8Bytes,
    /// The one connection that shouldn't get it, each being a task: a publisher that asked for no echo.
    pub skip: Option<task::Id>,
}

#[derive(Debug, Default)]
struct Topics {
    /// The number of each topic's latest message. Kept without subscribers too, because clients ignore numbers they
    /// have already seen.
    last_seq: HashMap<Topic, u64>,
    /// Those that someone subscribes to. A channel takes some 70 KB, so it doesn't outlive its subscribers for long.
    channels: HashMap<Topic, broadcast::Sender<Delivery>>,
}

#[derive(Debug, Default)]
pub struct Broker {
    topics: Mutex<Topics>,
}

impl Broker {
    /// Everything published to the topic from now on. Dropping the receiver unsubscribes.
    pub fn subscribe(&self, topic: &Topic) -> Result<broadcast::Receiver<Delivery>, FrameError> {
        let channels = &mut self.lock().channels;
        if let Some(channel) = channels.get(topic) {
            return Ok(channel.subscribe());
        }
        channels.retain(|_, channel| channel.receiver_count() > 0);
        if channels.len() >= MAX_ACTIVE_TOPICS {
            return Err(FrameError::TooManyTopics);
        }
        let (sender, receiver) = broadcast::channel(BACKLOG);
        channels.insert(topic.clone(), sender);
        Ok(receiver)
    }

    /// Sends `data` to the topic's subscribers, except `skip`, and returns its number: one higher than the topic's
    /// previous message. Numbering and sending happen under one lock, so every subscriber gets the messages in the
    /// order of their numbers.
    pub fn publish(&self, topic: &Topic, data: &RawValue, skip: Option<task::Id>) -> u64 {
        let mut topics = self.lock();
        let Topics { last_seq, channels } = &mut *topics;
        if last_seq.len() >= MAX_NUMBERED_TOPICS && !last_seq.contains_key(topic) {
            last_seq.retain(|topic, _| channels.contains_key(topic));
        }
        let last = last_seq.entry(topic.clone()).or_default();
        *last += 1;
        let seq = *last;
        if let Some(channel) = channels.get(topic).filter(|channel| channel.receiver_count() > 0) {
            let text = ServerFrame::Message { topic, seq, data }.encode().into();
            // It fails when the last subscriber left just now: then nobody misses it.
            let _: Result<_, _> = channel.send(Delivery { text, skip });
        }
        seq
    }

    /// How many topics someone subscribes to.
    pub fn active_topics(&self) -> usize {
        self.lock().channels.values().filter(|channel| channel.receiver_count() > 0).count()
    }

    fn lock(&self) -> MutexGuard<'_, Topics> {
        // A panic elsewhere can't leave the maps half changed, so carry on for everyone else.
        self.topics.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::Value;
    use tokio::sync::broadcast::error::{RecvError, TryRecvError};
    use tokio::task::JoinSet;

    use super::*;

    fn topic(name: &str) -> Topic {
        Topic::new(name).unwrap()
    }

    fn json(text: &str) -> Box<RawValue> {
        RawValue::from_string(text.to_owned()).unwrap()
    }

    fn seq(delivery: &Delivery) -> u64 {
        let frame: Value = serde_json::from_str(&delivery.text).unwrap();
        frame["seq"].as_u64().unwrap()
    }

    #[test]
    fn numbers_messages_per_topic() {
        let broker = Broker::default();
        assert_eq!(broker.publish(&topic("a"), &json("1"), None), 1);
        assert_eq!(broker.publish(&topic("a"), &json("2"), None), 2);
        assert_eq!(broker.publish(&topic("b"), &json("3"), None), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn all_subscribers_see_one_order_under_concurrent_publishers() {
        let broker = Arc::new(Broker::default());
        let mut receivers = [(); 3].map(|()| broker.subscribe(&topic("t")).unwrap());
        let mut publishers = JoinSet::new();
        for n in 0..8 {
            let broker = Arc::clone(&broker);
            publishers.spawn(async move {
                for i in 0..100 {
                    broker.publish(&topic("t"), &json(&format!(r#""{n}-{i}""#)), None);
                    task::yield_now().await;
                }
            });
        }
        publishers.join_all().await;

        let mut seen = Vec::new();
        for receiver in &mut receivers {
            let mut texts = Vec::new();
            for expected in 1..=800 {
                let delivery = receiver.recv().await.unwrap();
                assert_eq!(seq(&delivery), expected);
                texts.push(delivery.text);
            }
            seen.push(texts);
        }
        assert_eq!(seen[0], seen[1]);
        assert_eq!(seen[1], seen[2]);
    }

    #[tokio::test]
    async fn a_subscriber_that_falls_behind_lags_without_affecting_others() {
        let broker = Broker::default();
        let mut slow = broker.subscribe(&topic("t")).unwrap();
        let mut fast = broker.subscribe(&topic("t")).unwrap();
        for expected in 1..=BACKLOG as u64 + 1 {
            broker.publish(&topic("t"), &json("1"), None);
            assert_eq!(seq(&fast.recv().await.unwrap()), expected);
        }
        assert!(matches!(slow.recv().await, Err(RecvError::Lagged(1))));
    }

    #[test]
    fn a_new_subscriber_gets_nothing_from_before() {
        let broker = Broker::default();
        let _first = broker.subscribe(&topic("t")).unwrap();
        broker.publish(&topic("t"), &json("1"), None);
        let mut late = broker.subscribe(&topic("t")).unwrap();
        assert!(matches!(late.try_recv(), Err(TryRecvError::Empty)));
        broker.publish(&topic("t"), &json("2"), None);
        assert_eq!(seq(&late.try_recv().unwrap()), 2);
    }

    #[test]
    fn lets_go_of_channels_nobody_listens_to_but_keeps_counting() {
        let broker = Broker::default();
        let receiver = broker.subscribe(&topic("old")).unwrap();
        broker.publish(&topic("old"), &json("1"), None);
        assert_eq!(broker.active_topics(), 1);

        drop(receiver);
        assert_eq!(broker.active_topics(), 0);
        let _other = broker.subscribe(&topic("new")).unwrap();
        assert!(!broker.lock().channels.contains_key(&topic("old")));

        let mut back = broker.subscribe(&topic("old")).unwrap();
        assert_eq!(broker.publish(&topic("old"), &json("2"), None), 2);
        assert_eq!(seq(&back.try_recv().unwrap()), 2);
    }

    #[test]
    fn made_up_topics_cannot_fill_the_memory_or_disturb_those_in_use() {
        let broker = Broker::default();
        let _receiver = broker.subscribe(&topic("in use")).unwrap();
        broker.publish(&topic("in use"), &json("1"), None);
        for n in 0..MAX_NUMBERED_TOPICS {
            broker.publish(&topic(&format!("made up {n}")), &json("1"), None);
        }
        assert!(broker.lock().last_seq.len() < MAX_NUMBERED_TOPICS);
        assert_eq!(broker.publish(&topic("in use"), &json("2"), None), 2);
    }

    #[test]
    fn a_flood_of_subscriptions_only_keeps_new_topics_out() {
        let broker = Broker::default();
        let mut receivers: Vec<_> =
            (0..MAX_ACTIVE_TOPICS).map(|n| broker.subscribe(&topic(&n.to_string())).unwrap()).collect();
        assert_eq!(broker.subscribe(&topic("new")).unwrap_err(), FrameError::TooManyTopics);
        assert!(broker.subscribe(&topic("0")).is_ok());

        receivers.pop();
        assert!(broker.subscribe(&topic("new")).is_ok());
    }
}
