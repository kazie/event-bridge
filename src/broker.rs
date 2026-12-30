//! The topics: their numbering, their latest state, who is in them, and a tokio broadcast channel each to reach the
//! subscribers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::SystemTime;

use axum::extract::ws::Utf8Bytes;
use serde_json::value::RawValue;
use tokio::sync::broadcast;
use tokio::task;

use crate::protocol::{FrameError, Member, Publish, ServerFrame, Topic};
use crate::states::{Change, State, States};

/// How many messages a subscriber may fall behind before its receiver reports that it lagged.
pub const BACKLOG: usize = 1024;

/// How many topics can have subscribers at the same time. Their channels take up to some 350 MB, used or not, so without
/// a limit anyone could fill the memory by subscribing to made-up topics. Beyond it, the games being played go on, but new
/// ones can't start.
const MAX_ACTIVE_TOPICS: usize = 5_000;

/// How many topics keep their numbering. Far more than there are rooms in use, but without a limit anyone could fill the
/// memory by publishing to made-up topics. Beyond it, those without subscribers start over from 1.
const MAX_NUMBERED_TOPICS: usize = 100_000;

/// A frame on its way to a topic's subscribers.
#[derive(Debug, Clone)]
pub struct Delivery {
    content: Content,
    to: Audience,
}

#[derive(Debug, Clone)]
enum Content {
    /// The encoded frame, shared by all subscribers.
    Text(Utf8Bytes),
    /// A room as it was, for the one who joined. Not encoded before it is sent: while it waits, it shares the state and
    /// the members with all others. Copies would let a few short frames fill the memory.
    Room(Arc<Snapshot>),
}

#[derive(Debug)]
struct Snapshot {
    topic: Topic,
    state: Option<Arc<RawValue>>,
    members: Vec<Member>,
}

impl Delivery {
    pub fn into_text(self) -> Utf8Bytes {
        match self.content {
            Content::Text(text) => text,
            Content::Room(room) => {
                let Snapshot { topic, state, members } = &*room;
                ServerFrame::Room { topic, state: state.as_deref(), members }.encode().into()
            }
        }
    }

    /// Whether it is what a connection gets for joining.
    pub fn is_room(&self) -> bool {
        matches!(self.content, Content::Room(_))
    }

    /// Whether it is for this subscriber.
    pub fn is_for(&self, connection: task::Id, is_member: bool) -> bool {
        match self.to {
            Audience::Everyone => true,
            Audience::EveryoneBut(publisher) => connection != publisher,
            Audience::Only(joined) => connection == joined,
            Audience::Members => is_member,
        }
    }
}

/// Which of a topic's subscribers get a frame. All go through the same channel, so that everyone sees one order. Each
/// connection is a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Audience {
    Everyone,
    EveryoneBut(task::Id),
    Only(task::Id),
    /// Those who joined, and not only subscribed.
    Members,
}

/// A member, and the connections it has: more than one with a second tab, or for as long as a dead one isn't noticed.
#[derive(Debug)]
struct Presence {
    member: Member,
    connections: Vec<task::Id>,
}

/// A topic that is in use, or was until a moment ago.
#[derive(Debug)]
struct Active {
    channel: broadcast::Sender<Delivery>,
    /// In the order they joined.
    members: Vec<Presence>,
}

impl Active {
    fn has_subscribers(&self) -> bool {
        self.channel.receiver_count() > 0
    }

    /// A room whose members have all just lost their connection still is: they keep their places for a moment.
    fn is_in_use(&self) -> bool {
        self.has_subscribers() || !self.members.is_empty()
    }

    fn send(&self, frame: &ServerFrame, to: Audience) {
        if self.has_subscribers() {
            self.deliver(Content::Text(frame.encode().into()), to);
        }
    }

    fn deliver(&self, content: Content, to: Audience) {
        // It fails when the last subscriber left just now: then nobody misses it.
        let _: Result<_, _> = self.channel.send(Delivery { content, to });
    }

    /// Takes the connection from the member it belongs to, unless that is `except`.
    fn leave(&mut self, topic: &Topic, connection: task::Id, except: Option<&str>) {
        let is_theirs =
            |presence: &Presence| presence.connections.contains(&connection) && except != Some(&*presence.member.id);
        let Some(position) = self.members.iter().position(is_theirs) else { return };
        let connections = &mut self.members[position].connections;
        connections.retain(|&other| other != connection);
        if connections.is_empty() {
            let Presence { member, .. } = self.members.remove(position);
            self.send(&ServerFrame::Left { topic, id: &member.id }, Audience::Members);
        }
    }
}

#[derive(Debug, Default)]
struct Topics {
    /// The number of each topic's latest message. Kept without subscribers too, because clients ignore numbers they
    /// have already seen.
    last_seq: HashMap<Topic, u64>,
    /// Those in use. A channel takes some 70 KB, so it isn't kept for long after that.
    active: HashMap<Topic, Active>,
    states: States,
}

impl Topics {
    fn activate(&mut self, topic: &Topic) -> Result<&mut Active, FrameError> {
        if !self.active.contains_key(topic) {
            self.active.retain(|_, active| active.is_in_use());
            if self.active.len() >= MAX_ACTIVE_TOPICS {
                return Err(FrameError::TooManyTopics);
            }
        }
        let new = || Active { channel: broadcast::Sender::new(BACKLOG), members: Vec::new() };
        Ok(self.active.entry(topic.clone()).or_insert_with(new))
    }
}

#[derive(Debug, Default)]
pub struct Broker {
    topics: Mutex<Topics>,
}

impl Broker {
    /// Everything sent to the topic from now on. Dropping the receiver unsubscribes.
    pub fn subscribe(&self, topic: &Topic) -> Result<broadcast::Receiver<Delivery>, FrameError> {
        Ok(self.lock().activate(topic)?.channel.subscribe())
    }

    /// Subscribes, and lists the connection as a member. What the receiver gets first is the room as it is now, unless
    /// the connection was this member already. When the member is new or has changed, all members are told. The connection
    /// has to `leave` when it is done.
    pub fn join(
        &self,
        topic: &Topic,
        member: &Member,
        connection: task::Id,
    ) -> Result<broadcast::Receiver<Delivery>, FrameError> {
        let mut topics = self.lock();
        let state = topics.states.get(topic).map(|state| Arc::clone(&state.data));
        let active = topics.activate(topic)?;
        let receiver = active.channel.subscribe();
        active.leave(topic, connection, Some(&member.id));

        let known = active.members.iter_mut().find(|presence| presence.member.id == member.id);
        let (joined, changed) = if let Some(presence) = known {
            let joined = !presence.connections.contains(&connection);
            if joined {
                presence.connections.push(connection);
            }
            let changed = presence.member.info.get() != member.info.get();
            presence.member = member.clone();
            (joined, changed)
        } else {
            active.members.push(Presence { member: member.clone(), connections: vec![connection] });
            (true, true)
        };
        if joined {
            let members = active.members.iter().map(|presence| presence.member.clone()).collect();
            let room = Snapshot { topic: topic.clone(), state, members };
            active.deliver(Content::Room(Arc::new(room)), Audience::Only(connection));
        }
        if changed {
            let Member { id, info } = member;
            active.send(&ServerFrame::Member { topic, id, info }, Audience::Members);
        }
        Ok(receiver)
    }

    /// The other members are told, unless the member has another connection.
    pub fn leave(&self, topic: &Topic, connection: task::Id) {
        if let Some(active) = self.lock().active.get_mut(topic) {
            active.leave(topic, connection, None);
        }
    }

    /// Sends the message to the topic's subscribers, and returns its number: one higher than the topic's previous
    /// message. Numbering and sending happen under one lock, so every subscriber gets the messages in the order of their
    /// numbers. `publisher` is the connection that doesn't get it if it asked for no echo.
    pub fn publish(&self, message: &Publish, publisher: Option<task::Id>) -> Result<u64, FrameError> {
        let &Publish { ref topic, data, echo, state } = message;
        // Copied before anyone has to wait for it.
        let new_state = state.then(|| State::new(data));
        let mut topics = self.lock();
        let Topics { last_seq, active, states } = &mut *topics;
        if let Some(new_state) = new_state {
            states.change(topic, new_state, |topic| active.get(topic).is_some_and(Active::is_in_use))?;
        }
        if last_seq.len() >= MAX_NUMBERED_TOPICS && !last_seq.contains_key(topic) {
            last_seq.retain(|topic, _| active.contains_key(topic));
        }
        let last = last_seq.entry(topic.clone()).or_default();
        *last += 1;
        let seq = *last;
        if let Some(active) = active.get(topic) {
            let to = publisher.filter(|_| !echo).map_or(Audience::Everyone, Audience::EveryoneBut);
            active.send(&ServerFrame::Message { topic, seq, data, state }, to);
        }
        Ok(seq)
    }

    /// Forgets the states nobody has changed for long, except where someone still is.
    pub fn forget_old_states(&self, now: SystemTime) {
        let Topics { active, states, .. } = &mut *self.lock();
        states.forget_old(now, |topic| active.get(topic).is_some_and(Active::is_in_use));
    }

    /// Takes back what was saved.
    pub fn restore(&self, saved: Vec<(Topic, State)>) {
        self.lock().states.restore(saved);
    }

    /// The states that changed since the last call.
    pub fn take_unsaved(&self) -> Vec<Change> {
        self.lock().states.take_unsaved()
    }

    /// Every topic's state.
    pub fn all_states(&self) -> Vec<Change> {
        self.lock().states.all()
    }

    /// How many topics have a state.
    pub fn states(&self) -> usize {
        self.lock().states.len()
    }

    /// How many topics someone subscribes to.
    pub fn active_topics(&self) -> usize {
        self.lock().active.values().filter(|active| active.has_subscribers()).count()
    }

    fn lock(&self) -> MutexGuard<'_, Topics> {
        // A panic elsewhere can't leave the maps half changed, so carry on for everyone else.
        self.topics.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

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

    fn publish(broker: &Broker, name: &str, data: &str) -> u64 {
        let message = Publish { topic: topic(name), data: &json(data), echo: true, state: false };
        broker.publish(&message, None).unwrap()
    }

    fn set_state(broker: &Broker, name: &str, data: &str) -> Result<u64, FrameError> {
        broker.publish(&Publish { topic: topic(name), data: &json(data), echo: true, state: true }, None)
    }

    fn member(id: &str, info: &str) -> Member {
        Member { id: id.into(), info: json(info).into() }
    }

    /// An id for a connection. Its task never ends, so that no other gets the same.
    fn connection() -> task::Id {
        tokio::spawn(std::future::pending::<()>()).id()
    }

    /// What one connection to a room is sent.
    struct Client {
        connection: task::Id,
        receiver: broadcast::Receiver<Delivery>,
    }

    impl Client {
        fn join(broker: &Broker, id: &str, info: &str) -> Self {
            let connection = connection();
            Self { connection, receiver: broker.join(&topic("t"), &member(id, info), connection).unwrap() }
        }

        fn received(&mut self) -> Vec<String> {
            let mut texts = Vec::new();
            while let Ok(delivery) = self.receiver.try_recv() {
                if delivery.is_for(self.connection, true) {
                    texts.push(delivery.into_text().replace(r#","topic":"t""#, ""));
                }
            }
            texts
        }
    }

    fn seq(delivery: &Delivery) -> u64 {
        let frame: Value = serde_json::from_str(&delivery.clone().into_text()).unwrap();
        frame["seq"].as_u64().unwrap()
    }

    #[test]
    fn numbers_messages_per_topic() {
        let broker = Broker::default();
        assert_eq!(publish(&broker, "a", "1"), 1);
        assert_eq!(publish(&broker, "a", "2"), 2);
        assert_eq!(publish(&broker, "b", "3"), 1);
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
                    publish(&broker, "t", &format!(r#""{n}-{i}""#));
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
                texts.push(delivery.into_text());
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
            publish(&broker, "t", "1");
            assert_eq!(seq(&fast.recv().await.unwrap()), expected);
        }
        assert!(matches!(slow.recv().await, Err(RecvError::Lagged(1))));
    }

    #[test]
    fn a_new_subscriber_gets_nothing_from_before() {
        let broker = Broker::default();
        let _first = broker.subscribe(&topic("t")).unwrap();
        publish(&broker, "t", "1");
        let mut late = broker.subscribe(&topic("t")).unwrap();
        assert!(matches!(late.try_recv(), Err(TryRecvError::Empty)));
        publish(&broker, "t", "2");
        assert_eq!(seq(&late.try_recv().unwrap()), 2);
    }

    #[test]
    fn lets_go_of_channels_nobody_listens_to_but_keeps_counting() {
        let broker = Broker::default();
        let receiver = broker.subscribe(&topic("old")).unwrap();
        publish(&broker, "old", "1");
        assert_eq!(broker.active_topics(), 1);

        drop(receiver);
        assert_eq!(broker.active_topics(), 0);
        let _other = broker.subscribe(&topic("new")).unwrap();
        assert!(!broker.lock().active.contains_key(&topic("old")));

        let mut back = broker.subscribe(&topic("old")).unwrap();
        assert_eq!(publish(&broker, "old", "2"), 2);
        assert_eq!(seq(&back.try_recv().unwrap()), 2);
    }

    #[test]
    fn made_up_topics_cannot_fill_the_memory_or_disturb_those_in_use() {
        let broker = Broker::default();
        let _receiver = broker.subscribe(&topic("in use")).unwrap();
        publish(&broker, "in use", "1");
        for n in 0..MAX_NUMBERED_TOPICS {
            publish(&broker, &format!("made up {n}"), "1");
        }
        assert!(broker.lock().last_seq.len() < MAX_NUMBERED_TOPICS);
        assert_eq!(publish(&broker, "in use", "2"), 2);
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

    #[tokio::test]
    async fn a_room_is_sent_as_it_is_and_then_what_changes_in_order() {
        let broker = Broker::default();
        let mut ada = Client::join(&broker, "ada", "1");
        assert_eq!(
            ada.received(),
            [
                r#"{"op":"room","state":null,"members":[{"id":"ada","info":1}]}"#,
                r#"{"op":"member","id":"ada","info":1}"#
            ]
        );

        set_state(&broker, "t", r#"{"round":1}"#).unwrap();
        publish(&broker, "t", "2");
        let mut bob = Client::join(&broker, "bob", "null");
        broker.join(&topic("t"), &member("ada", "3"), ada.connection).unwrap();
        // Nothing has changed.
        broker.join(&topic("t"), &member("ada", "3"), ada.connection).unwrap();
        broker.leave(&topic("t"), bob.connection);
        broker.leave(&topic("t"), bob.connection);

        let since = [
            r#"{"op":"member","id":"bob","info":null}"#,
            r#"{"op":"member","id":"ada","info":3}"#,
            r#"{"op":"left","id":"bob"}"#,
        ];
        let before =
            [r#"{"op":"message","seq":1,"data":{"round":1},"state":true}"#, r#"{"op":"message","seq":2,"data":2}"#];
        assert_eq!(ada.received(), [&before[..], &since].concat());
        let room = r#"{"op":"room","state":{"round":1},"members":[{"id":"ada","info":1},{"id":"bob","info":null}]}"#;
        assert_eq!(bob.received(), [&[room], &since[..]].concat());
    }

    #[tokio::test]
    async fn a_member_stays_until_its_last_connection_leaves() {
        let broker = Broker::default();
        let mut watcher = Client::join(&broker, "watcher", "1");
        let first = Client::join(&broker, "ada", "1");
        let mut second = Client::join(&broker, "ada", "1");
        assert!(second.received()[0].contains(r#"[{"id":"watcher","info":1},{"id":"ada","info":1}]"#));
        watcher.received();

        broker.leave(&topic("t"), first.connection);
        assert_eq!(watcher.received(), [""; 0]);
        broker.leave(&topic("t"), second.connection);
        assert_eq!(watcher.received(), [r#"{"op":"left","id":"ada"}"#]);
    }

    #[tokio::test]
    async fn a_connection_is_one_member_at_a_time() {
        let broker = Broker::default();
        let mut client = Client::join(&broker, "ada", "1");
        client.received();
        broker.join(&topic("t"), &member("bob", "1"), client.connection).unwrap();
        assert_eq!(
            client.received(),
            [
                r#"{"op":"left","id":"ada"}"#,
                r#"{"op":"room","state":null,"members":[{"id":"bob","info":1}]}"#,
                r#"{"op":"member","id":"bob","info":1}"#
            ]
        );
    }

    #[tokio::test]
    async fn members_keep_their_places_while_all_are_away_for_a_moment() {
        let broker = Broker::default();
        let [ada, bob] = ["ada", "bob"].map(|id| Client::join(&broker, id, "1").connection);
        set_state(&broker, "t", "7").unwrap();
        // Someone elsewhere, which is when rooms without subscribers are cleared away. The state could go too.
        let _elsewhere = broker.subscribe(&topic("elsewhere")).unwrap();
        let next_week = SystemTime::now() + Duration::from_hours(7 * 24);
        broker.forget_old_states(next_week);
        let mut back = Client::join(&broker, "bob", "1");
        let room = &back.received()[0];
        assert!(room.contains(r#""state":7,"members":[{"id":"ada","info":1},{"id":"bob","info":1}]"#), "{room}");

        let connections = [ada, bob, back.connection];
        drop(back);
        for connection in connections {
            broker.leave(&topic("t"), connection);
        }
        let _elsewhere = broker.subscribe(&topic("elsewhere too")).unwrap();
        assert!(!broker.lock().active.contains_key(&topic("t")));
        broker.forget_old_states(next_week);
        assert_eq!(broker.states(), 0);
    }

    #[tokio::test]
    async fn rooms_on_their_way_share_the_state() {
        let broker = Broker::default();
        set_state(&broker, "t", &format!(r#""{}""#, "x".repeat(1024 * 1024))).unwrap();
        let _stuck = broker.subscribe(&topic("t")).unwrap();
        for _ in 0..100 {
            let client = Client::join(&broker, "ada", "1");
            broker.leave(&topic("t"), client.connection);
        }
        let state = Arc::clone(&broker.lock().states.get(&topic("t")).unwrap().data);
        // Ours, the one that is kept, and those on their way.
        assert_eq!(Arc::strong_count(&state), 102);
    }

    #[tokio::test]
    async fn frames_reach_only_those_they_are_for() {
        let [one, other] = [connection(), connection()];
        let for_whom = |to| {
            let delivery = Delivery { content: Content::Text("".into()), to };
            [delivery.is_for(one, true), delivery.is_for(one, false), delivery.is_for(other, true)]
        };
        assert_eq!(for_whom(Audience::Everyone), [true, true, true]);
        assert_eq!(for_whom(Audience::EveryoneBut(one)), [false, false, true]);
        assert_eq!(for_whom(Audience::Only(one)), [true, true, false]);
        assert_eq!(for_whom(Audience::Members), [true, false, true]);
    }

    #[test]
    fn the_state_is_the_latest_one_until_it_is_cleared() {
        let broker = Broker::default();
        let state = || broker.lock().states.get(&topic("t")).map(|state| state.data.get().to_owned());
        assert_eq!(set_state(&broker, "t", "1"), Ok(1));
        assert_eq!(set_state(&broker, "t", "2"), Ok(2));
        publish(&broker, "t", "3");
        assert_eq!(state(), Some("2".to_owned()));
        assert_eq!(set_state(&broker, "t", "null"), Ok(4));
        assert_eq!(state(), None);
        assert_eq!(broker.states(), 0);
    }

    #[test]
    fn a_flood_of_states_makes_room_by_forgetting_those_where_nobody_is() {
        let broker = Broker::default();
        let _receiver = broker.subscribe(&topic("in use")).unwrap();
        let large = format!(r#""{}""#, "x".repeat(25 * 1024 * 1024));
        set_state(&broker, "in use", &large).unwrap();
        set_state(&broker, "small", "1").unwrap();
        for name in ["a", "b", "c"] {
            assert!(set_state(&broker, name, &large).is_ok());
        }
        assert_eq!(broker.states(), 3);

        set_state(&broker, "d", &large).unwrap();
        let _receiver = broker.subscribe(&topic("d")).unwrap();
        // Refused as a whole: it isn't numbered either.
        assert_eq!(set_state(&broker, "f", &large), Err(FrameError::TooMuchState(topic("f"))));
        assert_eq!(publish(&broker, "f", "1"), 1);
        assert!(broker.lock().states.get(&topic("in use")).is_some());
        // Small ones aren't affected.
        assert!(broker.lock().states.get(&topic("small")).is_some());
        assert!(set_state(&broker, "f", "2").is_ok());
    }
}
