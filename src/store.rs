//! Saving the topics' states to a file, so that a game can go on after a restart. What counts is the broker's memory. The
//! file is a copy that a thread of its own keeps up to date, so nobody ever waits for the disk.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use redb::{
    Builder, ConcurrencyMode, Database, Error, ReadableDatabase, ReadableTable, TableDefinition, TableError,
    WriteTransaction,
};
use serde_json::value::RawValue;

use crate::App;
use crate::broker::Broker;
use crate::protocol::Topic;
use crate::states::{Change, State};

/// By topic: when it last changed, in milliseconds since 1970, and the JSON.
const STATES: TableDefinition<&str, (u64, &str)> = TableDefinition::new("states");

/// The default, 1 GiB, is as much as the whole container may use.
const CACHE_BYTES: usize = 8 * 1024 * 1024;

/// What a crash can lose.
const SAVE_PERIOD: Duration = Duration::from_secs(1);

/// How long to wait after a failure, such as a full disk.
const RETRY_PERIOD: Duration = Duration::from_mins(1);

const CLEANUP_PERIOD: Duration = Duration::from_hours(1);

fn options() -> Builder {
    let mut options = Builder::new();
    options
        .set_cache_size(CACHE_BYTES)
        // Others may read the file meanwhile: `event-bridge states`.
        .set_concurrency_mode(ConcurrencyMode::SingleWriter)
        // A damaged file is then an error, and doesn't cause a panic later.
        .set_check_integrity_on_open(true);
    options
}

/// The file, for the one process that writes to it.
struct Store(Database);

impl Store {
    /// Opens the file, or makes a new one.
    fn open(path: &Path) -> Result<Self, Error> {
        Ok(Self(options().create(path)?))
    }

    fn load(&self) -> Result<Vec<(Topic, State)>, Error> {
        // Everything was valid when it was saved. If the rules have changed since, that game starts anew.
        let valid = |SavedState { topic, changed, data }| {
            let data = RawValue::from_string(data).ok()?.into();
            Some((Topic::new(&topic).ok()?, State { data, changed }))
        };
        Ok(read_from(&self.0)?.into_iter().filter_map(valid).collect())
    }

    fn save(&self, changes: &[Change]) -> Result<(), Error> {
        let transaction = self.0.begin_write()?;
        write(&transaction, changes)?;
        transaction.commit()?;
        Ok(())
    }

    /// Saves these states in place of all that are in the file.
    fn replace(&self, states: &[Change]) -> Result<(), Error> {
        let transaction = self.0.begin_write()?;
        transaction.delete_table(STATES)?;
        write(&transaction, states)?;
        transaction.commit()?;
        Ok(())
    }
}

fn write(transaction: &WriteTransaction, changes: &[Change]) -> Result<(), Error> {
    let mut table = transaction.open_table(STATES)?;
    for (topic, state) in changes {
        if let Some(State { data, changed }) = state {
            let millis = changed.duration_since(UNIX_EPOCH).unwrap_or_default().as_millis();
            table.insert(topic.as_str(), (u64::try_from(millis).unwrap_or(u64::MAX), data.get()))?;
        } else {
            table.remove(topic.as_str())?;
        }
    }
    Ok(())
}

/// The thread that saves what changes, and forgets what is old.
pub struct Saver {
    thread: JoinHandle<()>,
    stop: Sender<()>,
}

impl Saver {
    /// Gives the broker the states in the file, if there is one, and from then on saves them. Without a file, or while it
    /// can't be used, the states are only in memory: the games matter more than their copy.
    pub fn start(app: &App) -> Self {
        let file = app.config.state_file.clone().map(|path| {
            let opened = Store::open(&path).and_then(|store| Ok((store.load()?, store)));
            let store = match opened {
                Ok((states, store)) => {
                    tracing::info!(states = states.len(), "saving the states");
                    app.broker.restore(states);
                    Ok(store)
                }
                Err(error) => {
                    tracing::error!("{} can't be used, trying again every minute: {error}", path.display());
                    Err(Instant::now() + RETRY_PERIOD)
                }
            };
            File { path, store }
        });
        app.saving.store(file.as_ref().is_some_and(|file| file.store.is_ok()), Ordering::Relaxed);

        let (stop, stopped) = channel();
        let (broker, saving) = (Arc::clone(&app.broker), Arc::clone(&app.saving));
        let thread = thread::spawn(move || keep_saving(&broker, file, &saving, &stopped));
        Self { thread, stop }
    }

    /// Saves the last changes.
    pub fn finish(self) {
        drop(self.stop);
        if self.thread.join().is_err() {
            tracing::error!("saving the states ended with a panic");
        }
    }
}

struct File {
    path: PathBuf,
    /// After a failure, when to try again: the library wants the file to be opened again then.
    store: Result<Store, Instant>,
}

impl File {
    /// Saves the changes since the last call, if it is time to.
    fn save(&mut self, changes: &[Change], broker: &Broker, is_last: bool) {
        let result = match self.store {
            Ok(_) if changes.is_empty() => return,
            Ok(ref store) => store.save(changes),
            Err(retry_at) if Instant::now() < retry_at && !is_last => return,
            Err(_) => self.start_over(broker),
        };
        if let Err(error) = result {
            if self.store.is_ok() {
                tracing::error!("saving the states failed, trying again every minute: {error}");
            }
            self.store = Err(Instant::now() + RETRY_PERIOD);
        }
    }

    /// Saves everything: nobody has kept a list of what changed since the failure, which could get long.
    fn start_over(&mut self, broker: &Broker) -> Result<(), Error> {
        let store = Store::open(&self.path)?;
        store.replace(&broker.all_states())?;
        self.store = Ok(store);
        tracing::info!("saving the states again");
        Ok(())
    }
}

fn keep_saving(broker: &Broker, mut file: Option<File>, saving: &AtomicBool, stopped: &Receiver<()>) {
    let mut next_cleanup = Instant::now() + CLEANUP_PERIOD;
    loop {
        let is_last = stopped.recv_timeout(SAVE_PERIOD) != Err(RecvTimeoutError::Timeout);
        if Instant::now() >= next_cleanup {
            broker.forget_old_states(SystemTime::now());
            next_cleanup = Instant::now() + CLEANUP_PERIOD;
        }
        // Taken even when they can't be saved, or they would pile up.
        let changes = broker.take_unsaved();
        if let Some(file) = &mut file {
            file.save(&changes, broker, is_last);
            saving.store(file.store.is_ok(), Ordering::Relaxed);
        }
        if is_last {
            return;
        }
    }
}

/// A state as it is in the file.
pub struct SavedState {
    pub topic: String,
    pub changed: SystemTime,
    pub data: String,
}

/// What is in the file, for a person to look at. A bridge may be using it meanwhile.
pub fn read(path: &Path) -> Result<Vec<SavedState>, Error> {
    read_from(&options().open_read_only(path)?)
}

fn read_from(database: &impl ReadableDatabase) -> Result<Vec<SavedState>, Error> {
    let table = match database.begin_read()?.open_table(STATES) {
        // Nothing has been saved yet.
        Err(TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        table => table?,
    };
    let mut states = Vec::new();
    for entry in table.iter()? {
        let (topic, value) = entry?;
        let (changed, data) = value.value();
        states.push(SavedState {
            topic: topic.value().to_owned(),
            changed: UNIX_EPOCH + Duration::from_millis(changed),
            data: data.to_owned(),
        });
    }
    Ok(states)
}

#[cfg(test)]
mod tests {
    use std::{env, fs, process};

    use super::*;
    use crate::protocol::Publish;

    #[test]
    fn saves_everything_once_a_failure_is_over() {
        let folder = env::temp_dir().join(format!("event-bridge-test-{}", process::id()));
        let path = folder.join("state.redb");
        let broker = Broker::default();
        let set = |topic: &str, data: &str| {
            let data = RawValue::from_string(data.to_owned()).unwrap();
            broker.publish(&Publish { topic: Topic::new(topic).unwrap(), data: &data, echo: true, state: true }, None)
        };
        let saved = || {
            let states = read(&path).unwrap().into_iter();
            states.map(|SavedState { topic, data, .. }| (topic, data)).collect::<Vec<_>>()
        };
        let mut file = File { path: path.clone(), store: Err(Instant::now()) };
        set("a", "1").unwrap();
        file.save(&broker.take_unsaved(), &broker, false);
        assert!(file.store.is_err());

        fs::create_dir(&folder).unwrap();
        set("b", "1").unwrap();
        file.save(&broker.take_unsaved(), &broker, false);
        assert!(file.store.is_err(), "not before it is time");
        file.save(&[], &broker, true);
        assert_eq!(saved(), [("a".into(), "1".into()), ("b".into(), "1".into())]);

        // What is gone by the time it works again is gone from the file too.
        file.store = Err(Instant::now());
        set("a", "null").unwrap();
        broker.take_unsaved();
        file.save(&[], &broker, false);
        assert_eq!(saved(), [("b".into(), "1".into())]);

        set("b", "2").unwrap();
        file.save(&broker.take_unsaved(), &broker, false);
        assert_eq!(saved(), [("b".into(), "2".into())]);
        fs::remove_dir_all(folder).unwrap();
    }
}
