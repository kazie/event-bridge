//! The latest state of each topic, and which of them still have to be saved.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use serde_json::value::RawValue;

use crate::protocol::{FrameError, Topic};

/// How much memory all small states may take together, and all large ones. Apart, because a few clients can fill theirs
/// with large ones, and that must not stop the games, whose states are small.
const MAX_BYTES: usize = 64 * 1024 * 1024;

const MAX_SMALL_BYTES: usize = 16 * 1024;

/// What a state takes besides its data and its topic's name, roughly.
const OVERHEAD_BYTES: usize = 512;

/// How long a state is kept after its last change once nobody is there: a game can go on the next evening.
const LIFETIME: Duration = Duration::from_hours(48);

#[derive(Debug, Clone)]
pub struct State {
    pub data: Arc<RawValue>,
    pub changed: SystemTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Size {
    Small,
    Large,
}

impl Size {
    fn of(data: &RawValue) -> Self {
        if data.get().len() <= MAX_SMALL_BYTES { Self::Small } else { Self::Large }
    }
}

impl State {
    /// A state from now on, or none for `null`.
    pub fn new(data: &RawValue) -> Option<Self> {
        (data.get() != "null").then(|| Self { data: data.to_owned().into(), changed: SystemTime::now() })
    }
}

/// A state to save, or `None` for one that is gone.
pub type Change = (Topic, Option<State>);

#[derive(Debug, Default)]
pub struct States {
    latest: HashMap<Topic, State>,
    /// What the small ones take, and the large ones.
    bytes: [usize; 2],
    /// Those that changed since `take_unsaved`.
    unsaved: HashSet<Topic>,
}

impl States {
    pub fn get(&self, topic: &Topic) -> Option<&State> {
        self.latest.get(topic)
    }

    pub fn len(&self) -> usize {
        self.latest.len()
    }

    /// Replaces the topic's state, or forgets it. If there is no room for it, forgets those of its
    /// size of all topics that aren't `is_in_use` first.
    pub fn change(
        &mut self,
        topic: &Topic,
        state: Option<State>,
        is_in_use: impl Fn(&Topic) -> bool,
    ) -> Result<(), FrameError> {
        if let Some(State { data, .. }) = &state
            && !self.fits(topic, data)
        {
            let size = Size::of(data);
            self.retain(|topic, state| is_in_use(topic) || Size::of(&state.data) != size);
            if !self.fits(topic, data) {
                return Err(FrameError::TooMuchState(topic.clone()));
            }
        }
        self.set(topic, state);
        Ok(())
    }

    fn set(&mut self, topic: &Topic, state: Option<State>) {
        if let Some(State { data, .. }) = &state {
            self.bytes[Size::of(data) as usize] += bytes(topic, data);
        }
        let previous = match state {
            Some(state) => self.latest.insert(topic.clone(), state),
            None => self.latest.remove(topic),
        };
        if let Some(State { data, .. }) = &previous {
            self.bytes[Size::of(data) as usize] -= bytes(topic, data);
        }
        if previous.is_some() || self.latest.contains_key(topic) {
            self.unsaved.insert(topic.clone());
        }
    }

    /// Whether there is room for `data` in place of what the topic has now.
    fn fits(&self, topic: &Topic, data: &RawValue) -> bool {
        let size = Size::of(data);
        let previous = self.get(topic).filter(|previous| Size::of(&previous.data) == size);
        let freed = previous.map_or(0, |previous| bytes(topic, &previous.data));
        self.bytes[size as usize] - freed + bytes(topic, data) <= MAX_BYTES
    }

    /// Forgets those nobody has changed for long, except of the topics that are `is_in_use`.
    pub fn forget_old(&mut self, now: SystemTime, is_in_use: impl Fn(&Topic) -> bool) {
        // A clock that was set back makes nothing old.
        let is_old = |state: &State| now.duration_since(state.changed).is_ok_and(|age| age >= LIFETIME);
        self.retain(|topic, state| !is_old(state) || is_in_use(topic));
    }

    fn retain(&mut self, keep: impl Fn(&Topic, &State) -> bool) {
        let unwanted: Vec<_> =
            self.latest.iter().filter(|(topic, state)| !keep(topic, state)).map(|(topic, _)| topic.clone()).collect();
        for topic in unwanted {
            self.set(&topic, None);
        }
    }

    /// Takes back what was saved.
    pub fn restore(&mut self, saved: Vec<(Topic, State)>) {
        for (topic, state) in saved {
            if self.fits(&topic, &state.data) {
                self.set(&topic, Some(state));
            }
        }
        self.unsaved.clear();
    }

    /// What changed since the last call.
    pub fn take_unsaved(&mut self) -> Vec<Change> {
        let Self { latest, unsaved, .. } = self;
        unsaved
            .drain()
            .map(|topic| {
                let state = latest.get(&topic).cloned();
                (topic, state)
            })
            .collect()
    }

    pub fn all(&self) -> Vec<Change> {
        self.latest.iter().map(|(topic, state)| (topic.clone(), Some(state.clone()))).collect()
    }
}

fn bytes(topic: &Topic, data: &RawValue) -> usize {
    topic.as_str().len() + data.get().len() + OVERHEAD_BYTES
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(name: &str) -> Topic {
        Topic::new(name).unwrap()
    }

    fn state(json: &str) -> State {
        State { data: RawValue::from_string(json.to_owned()).unwrap().into(), changed: SystemTime::now() }
    }

    fn unsaved(states: &mut States) -> Vec<(String, Option<String>)> {
        let data = |state: State| state.data.get().to_owned();
        let mut unsaved: Vec<_> = states
            .take_unsaved()
            .into_iter()
            .map(|(topic, state)| (topic.as_str().to_owned(), state.map(data)))
            .collect();
        unsaved.sort();
        unsaved
    }

    #[test]
    fn hands_out_only_the_newest_of_what_changed() {
        let mut states = States::default();
        states.set(&topic("a"), Some(state("1")));
        states.set(&topic("a"), Some(state("2")));
        states.set(&topic("b"), Some(state("3")));
        states.set(&topic("b"), None);
        assert_eq!(unsaved(&mut states), [("a".into(), Some("2".into())), ("b".into(), None)]);
        assert_eq!(unsaved(&mut states), []);
    }

    #[test]
    fn has_nothing_to_save_for_a_topic_that_never_had_a_state() {
        let mut states = States::default();
        states.set(&topic("a"), None);
        assert_eq!(unsaved(&mut states), []);
    }

    #[test]
    fn does_not_save_again_what_it_restored() {
        let mut states = States::default();
        states.restore(vec![(topic("a"), state("1"))]);
        assert_eq!(states.get(&topic("a")).unwrap().data.get(), "1");
        assert_eq!(unsaved(&mut states), []);
    }

    #[test]
    fn counts_the_memory_it_takes() {
        let mut states = States::default();
        let large = state(&format!(r#""{}""#, "x".repeat(MAX_BYTES - 2 - OVERHEAD_BYTES - 1)));
        assert!(states.fits(&topic("a"), &large.data));
        states.set(&topic("a"), Some(large.clone()));
        // In place of the one there is, but not next to it.
        assert!(states.fits(&topic("a"), &large.data));
        let smallest_large = state(&format!(r#""{}""#, "x".repeat(MAX_SMALL_BYTES - 1)));
        assert!(!states.fits(&topic("b"), &smallest_large.data));
        // Small ones have their own.
        assert!(states.fits(&topic("b"), &state("1").data));

        states.set(&topic("a"), Some(state("1")));
        assert!(states.fits(&topic("b"), &smallest_large.data));
        states.retain(|_, _| false);
        assert_eq!((states.len(), states.bytes), (0, [0, 0]));
    }

    #[test]
    fn forgets_old_states_where_nobody_is() {
        let mut states = States::default();
        for name in ["empty", "in use"] {
            states.set(&topic(name), Some(state("1")));
        }
        let is_in_use = |topic: &Topic| topic.as_str() == "in use";
        let changed = states.get(&topic("empty")).unwrap().changed;
        states.forget_old(changed + LIFETIME - Duration::from_secs(1), is_in_use);
        assert_eq!(states.len(), 2);
        states.forget_old(changed - LIFETIME, is_in_use);
        assert_eq!(states.len(), 2);

        states.take_unsaved();
        states.forget_old(changed + LIFETIME + Duration::from_secs(1), is_in_use);
        assert!(states.get(&topic("empty")).is_none());
        assert!(states.get(&topic("in use")).is_some());
        assert_eq!(unsaved(&mut states), [("empty".into(), None)]);
    }
}
