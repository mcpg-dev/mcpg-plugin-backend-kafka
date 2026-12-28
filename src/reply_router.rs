//! Correlated reply delivery for the request/reply binding.
//!
//! One reader task per client bundle consumes every partition of each reply
//! topic through a manual assignment and hands each record to the call that
//! waits on its `correlation_id` header. A call is registered, and its reply
//! topic assigned at the topic's high watermark, before its request is
//! produced, so its reply is always at or after the reader's position.
//!
//! The assignment is manual, not a group subscription: every plugin instance
//! reads every reply partition, whatever `group_id` it is configured with, and
//! commits no offsets. A partition added to a reply topic while the plugin runs
//! is found at the next call that rechecks the topic (at most once every
//! [`PARTITION_RECHECK`]) and is read from its beginning.
//!
//! The reply consumer is created at the first call, and its reader starts with
//! it, so a client that is never called holds no consumer, and every consumer
//! that exists is drained. A reader that stops takes its consumer with it; the
//! next call creates both again.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mcpg_plugin_protocol::BackendError;
use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, ConsumerContext, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Headers;
use rdkafka::statistics::Statistics;
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::{Message, Offset, TopicPartitionList};
use tokio::sync::oneshot;
use tracing::{debug, warn};

/// Calls that may wait for a reply on one client bundle at the same time.
pub const MAX_WAITING_CALLS: usize = 4096;

/// How often a call rechecks the partition count of its reply topic.
pub const PARTITION_RECHECK: Duration = Duration::from_secs(5);

/// Budget for one metadata or watermark request to the cluster.
const METADATA_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a call waits for a reply topic that is new, or has a partition
/// without a leader.
pub const TOPIC_READY_GRACE: Duration = Duration::from_secs(10);

/// How often a call looks again at a reply topic that is not ready.
const TOPIC_READY_POLL: Duration = Duration::from_millis(250);

/// How long no broker may be up before the waiting calls fail.
pub const BROKERS_DOWN_GRACE: Duration = Duration::from_secs(10);

/// How often librdkafka reports the broker states.
const STATISTICS_INTERVAL: Duration = Duration::from_secs(1);

/// The correlation header the binding sets on a request and reads on a reply.
pub const CORRELATION_HEADER: &str = "correlation_id";

const READER_STOPPED: &str = "the Kafka reply reader stopped; retry the call";

type ReplySender = oneshot::Sender<Result<Vec<u8>, BackendError>>;

/// What became of one record read from a reply topic.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Delivery {
    /// A waiting call took it.
    Delivered,
    /// Its `correlation_id` names no waiting call: late, or another client's.
    Unknown,
    /// It has no `correlation_id` header.
    Missing,
}

/// The calls that wait for a reply, by correlation id, and whether a reader
/// runs to answer them. Both live under one lock, so a call never registers
/// with a reader that has already failed the waiting calls for the last time.
#[derive(Default)]
pub(crate) struct Waiting {
    calls: HashMap<String, ReplySender>,
    /// The generation of the newest reader, and whether it still runs.
    generation: u64,
    running: bool,
}

impl Waiting {
    pub(crate) fn register(
        &mut self,
        correlation_id: &str,
        tx: ReplySender,
    ) -> Result<(), BackendError> {
        if !self.running {
            return Err(BackendError::Transport {
                message: READER_STOPPED.into(),
            });
        }
        if self.calls.len() >= MAX_WAITING_CALLS {
            return Err(BackendError::Transport {
                message: format!(
                    "{MAX_WAITING_CALLS} Kafka calls already wait for a reply on this client"
                ),
            });
        }
        self.calls.insert(correlation_id.to_owned(), tx);
        Ok(())
    }

    pub(crate) fn remove(&mut self, correlation_id: &str) {
        self.calls.remove(correlation_id);
    }

    /// Hands `payload` to the call waiting on `correlation_id`. The payload is
    /// copied only for a waiting call: every instance reads every reply.
    pub(crate) fn deliver(&mut self, correlation_id: Option<&[u8]>, payload: &[u8]) -> Delivery {
        let Some(id) = correlation_id else {
            return Delivery::Missing;
        };
        let Some(tx) = std::str::from_utf8(id)
            .ok()
            .and_then(|id| self.calls.remove(id))
        else {
            return Delivery::Unknown;
        };
        // A call that gave up between the lookup and the send drops its
        // receiver; the reply then belongs to nobody, which is what the
        // timeout already told that caller.
        let _ = tx.send(Ok(payload.to_vec()));
        Delivery::Delivered
    }

    pub(crate) fn fail_all(&mut self, message: &str) {
        for (_, tx) in self.calls.drain() {
            let _ = tx.send(Err(BackendError::Transport {
                message: message.to_owned(),
            }));
        }
    }

    /// Marks a new reader as running and returns its generation.
    pub(crate) fn start_reader(&mut self) -> u64 {
        self.generation += 1;
        self.running = true;
        self.generation
    }

    /// Ends reader `generation`: fails every waiting call, unless a newer
    /// reader has already replaced it.
    pub(crate) fn stop_reader(&mut self, generation: u64, message: &str) {
        if self.generation == generation && self.running {
            self.running = false;
            self.fail_all(message);
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.calls.len()
    }
}

/// Removes a call from [`Waiting`] when the call ends for any reason: reply,
/// timeout, error, or a dropped future.
struct WaitingEntry {
    waiting: Arc<Mutex<Waiting>>,
    correlation_id: String,
}

impl Drop for WaitingEntry {
    fn drop(&mut self) {
        lock(&self.waiting).remove(&self.correlation_id);
    }
}

/// Stops its reader's generation when the reader task ends, also by a panic
/// or an abort.
struct StopReaderOnExit {
    waiting: Arc<Mutex<Waiting>>,
    generation: u64,
}

impl Drop for StopReaderOnExit {
    fn drop(&mut self) {
        lock(&self.waiting).stop_reader(self.generation, READER_STOPPED);
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The reply consumer's context. librdkafka reconnects by itself and reports
/// a lost broker only as a client error, never as a consumed record, so the
/// broker states in its statistics decide when the waiting calls fail: a short
/// blip is waited through, and no broker up for [`BROKERS_DOWN_GRACE`] fails
/// every waiting call.
pub struct ReplyContext {
    waiting: Arc<Mutex<Waiting>>,
    down_since: Mutex<Option<Instant>>,
}

impl ClientContext for ReplyContext {
    fn error(&self, error: KafkaError, reason: &str) {
        warn!(error = %error, %reason, "Kafka reply client error");
    }

    fn stats(&self, statistics: Statistics) {
        let up = statistics
            .brokers
            .values()
            .any(|b| b.nodeid >= 0 && b.state == "UP");
        let mut down_since = lock(&self.down_since);
        if up {
            *down_since = None;
            return;
        }
        let since = *down_since.get_or_insert_with(Instant::now);
        if since.elapsed() >= BROKERS_DOWN_GRACE {
            let mut waiting = lock(&self.waiting);
            if waiting.len() > 0 {
                warn!(
                    calls = waiting.len(),
                    "no Kafka broker is up; failing the calls that wait for a reply"
                );
                waiting.fail_all(&format!(
                    "no Kafka broker has been reachable for {} s",
                    since.elapsed().as_secs()
                ));
            }
        }
    }
}

impl ConsumerContext for ReplyContext {}

type ReplyConsumer = StreamConsumer<ReplyContext>;

/// When each reply topic's partitions were last checked.
type Checked = Arc<tokio::sync::Mutex<HashMap<String, Instant>>>;

/// A reply consumer and the reader that drains it.
struct Active {
    consumer: Arc<ReplyConsumer>,
    checked: Checked,
    reader: tokio::task::JoinHandle<()>,
}

/// Owns the reply consumer of one client bundle. See the module docs.
pub struct ReplyRouter {
    config: ClientConfig,
    waiting: Arc<Mutex<Waiting>>,
    active: Mutex<Option<Active>>,
}

impl ReplyRouter {
    /// Keeps `config` for the reply consumer that the first call creates.
    pub fn new(config: &ClientConfig) -> Self {
        let mut config = config.clone();
        config.set(
            "statistics.interval.ms",
            STATISTICS_INTERVAL.as_millis().to_string(),
        );
        Self {
            config,
            waiting: Arc::new(Mutex::new(Waiting::default())),
            active: Mutex::new(None),
        }
    }

    /// Runs one request/reply round trip: assigns `response_topic`, registers
    /// `correlation_id`, runs `produce`, and waits for the reply until
    /// `deadline`.
    pub async fn call<F>(
        &self,
        response_topic: &str,
        correlation_id: &str,
        deadline: tokio::time::Instant,
        timeout_ms: u64,
        produce: F,
    ) -> Result<Vec<u8>, BackendError>
    where
        F: std::future::Future<Output = Result<(), BackendError>>,
    {
        let timeout = || BackendError::Timeout { timeout_ms };
        let (consumer, checked) = self.start()?;
        tokio::time::timeout_at(deadline, assign(consumer, checked, response_topic))
            .await
            .map_err(|_| timeout())??;

        let (tx, rx) = oneshot::channel();
        lock(&self.waiting).register(correlation_id, tx)?;
        let _entry = WaitingEntry {
            waiting: Arc::clone(&self.waiting),
            correlation_id: correlation_id.to_owned(),
        };

        tokio::time::timeout_at(deadline, produce)
            .await
            .map_err(|_| timeout())??;

        match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(_)) => Err(BackendError::Transport {
                message: READER_STOPPED.into(),
            }),
            Err(_) => Err(timeout()),
        }
    }

    /// The number of calls waiting for a reply.
    pub fn waiting(&self) -> usize {
        lock(&self.waiting).len()
    }

    /// Whether a reply consumer exists.
    pub fn has_consumer(&self) -> bool {
        lock(&self.active).is_some()
    }

    /// Returns the running consumer. Creates it, and starts its reader on the
    /// current runtime, on the first call and after the reader stopped.
    fn start(&self) -> Result<(Arc<ReplyConsumer>, Checked), BackendError> {
        let mut active = lock(&self.active);
        if let Some(a) = active.as_ref()
            && lock(&self.waiting).running
        {
            return Ok((Arc::clone(&a.consumer), Arc::clone(&a.checked)));
        }
        if let Some(stopped) = active.take() {
            stopped.reader.abort();
        }
        let consumer: ReplyConsumer = self
            .config
            .create_with_context(ReplyContext {
                waiting: Arc::clone(&self.waiting),
                down_since: Mutex::new(None),
            })
            .map_err(|e| BackendError::Transport {
                message: format!("failed to create the Kafka reply consumer: {e}"),
            })?;
        let consumer = Arc::new(consumer);
        let generation = lock(&self.waiting).start_reader();
        let reader = tokio::spawn(read_replies(
            Arc::clone(&consumer),
            Arc::clone(&self.waiting),
            generation,
        ));
        let checked = Checked::default();
        *active = Some(Active {
            consumer: Arc::clone(&consumer),
            checked: Arc::clone(&checked),
            reader,
        });
        Ok((consumer, checked))
    }
}

impl Drop for ReplyRouter {
    fn drop(&mut self) {
        if let Some(a) = lock(&self.active).take() {
            a.reader.abort();
        }
    }
}

fn transport(topic: &str, e: impl std::fmt::Display) -> BackendError {
    BackendError::Transport {
        message: format!("reply topic '{topic}': {e}"),
    }
}

/// Why the partitions of a reply topic are not assigned.
struct NotAssigned {
    reason: String,
    /// The topic can be ready in a moment, so the caller tries again.
    not_ready: bool,
}

impl From<KafkaError> for NotAssigned {
    fn from(e: KafkaError) -> Self {
        Self {
            not_ready: e.rdkafka_error_code().is_some_and(is_not_ready),
            reason: e.to_string(),
        }
    }
}

/// Whether `code` says that the cluster has not chosen a leader yet, has not
/// told every broker about a new topic yet, or lost a connection.
fn is_not_ready(code: RDKafkaErrorCode) -> bool {
    use RDKafkaErrorCode::{
        BrokerTransportFailure, LeaderNotAvailable, NotLeaderForPartition, UnknownPartition,
        UnknownTopic, UnknownTopicOrPartition,
    };
    matches!(
        code,
        BrokerTransportFailure
            | LeaderNotAvailable
            | NotLeaderForPartition
            | UnknownPartition
            | UnknownTopic
            | UnknownTopicOrPartition
    )
}

/// Assigns the partitions of `topic`, and waits up to [`TOPIC_READY_GRACE`]
/// for a topic that is not ready. Nothing is produced before it returns, so a
/// wait repeats no request.
async fn assign(
    consumer: Arc<ReplyConsumer>,
    checked: Checked,
    topic: &str,
) -> Result<(), BackendError> {
    let started = Instant::now();
    loop {
        match assign_once(Arc::clone(&consumer), Arc::clone(&checked), topic).await {
            Err(e) if e.not_ready && started.elapsed() < TOPIC_READY_GRACE => {
                debug!(topic, reason = %e.reason, "the Kafka reply topic is not ready; waiting");
                tokio::time::sleep(TOPIC_READY_POLL).await;
            }
            result => return result.map_err(|e| transport(topic, e.reason)),
        }
    }
}

/// Adds the partitions of `topic` that the consumer does not read yet, at
/// most once every [`PARTITION_RECHECK`]. The blocking task owns the lock and
/// records the check, so a call that gives up while it runs leaves the state
/// as complete as the assignment itself.
async fn assign_once(
    consumer: Arc<ReplyConsumer>,
    checked: Checked,
    topic: &str,
) -> Result<(), NotAssigned> {
    let mut checked = checked.lock_owned().await;
    if checked
        .get(topic)
        .is_some_and(|at| at.elapsed() < PARTITION_RECHECK)
    {
        return Ok(());
    }
    let name = topic.to_owned();
    tokio::task::spawn_blocking(move || {
        let result = add_partitions(&consumer, &name);
        if result.is_ok() {
            checked.insert(name, Instant::now());
        }
        result
    })
    .await
    .map_err(|e| NotAssigned {
        reason: e.to_string(),
        not_ready: false,
    })?
}

/// Blocking: assigns the partitions of `topic` that are not in the consumer's
/// assignment. A topic not read yet starts at its high watermark; a partition
/// found later starts at its beginning, because replies may already be in it.
/// A failed recheck of a topic that is already read is only logged: its
/// partitions are still read.
fn add_partitions(consumer: &ReplyConsumer, topic: &str) -> Result<(), NotAssigned> {
    let known: HashSet<i32> = consumer
        .assignment()?
        .elements_for_topic(topic)
        .iter()
        .map(|e| e.partition())
        .collect();
    match assign_new(consumer, topic, &known) {
        Err(e) if !known.is_empty() => {
            warn!(topic, error = %e.reason, "rechecking a Kafka reply topic failed; reading its known partitions");
            Ok(())
        }
        other => other,
    }
}

fn assign_new(
    consumer: &ReplyConsumer,
    topic: &str,
    known: &HashSet<i32>,
) -> Result<(), NotAssigned> {
    let first = known.is_empty();
    let metadata = consumer.fetch_metadata(Some(topic), METADATA_TIMEOUT)?;
    let described = metadata.topics().iter().find(|t| t.name() == topic);
    if let Some(error) = described.and_then(|t| t.error()) {
        return Err(KafkaError::MetadataFetch(error.into()).into());
    }
    let found: HashSet<i32> = described
        .map(|t| t.partitions().iter().map(|p| p.id()).collect())
        .unwrap_or_default();
    if found.is_empty() {
        return Err(NotAssigned {
            reason: "the topic has no partition".into(),
            not_ready: true,
        });
    }
    let mut added = TopicPartitionList::new();
    for &partition in found.difference(known) {
        let offset = if first {
            let (_, high) = consumer.fetch_watermarks(topic, partition, METADATA_TIMEOUT)?;
            Offset::Offset(high)
        } else {
            Offset::Beginning
        };
        added.add_partition_offset(topic, partition, offset)?;
    }
    if added.count() > 0 {
        consumer.incremental_assign(&added)?;
        debug!(
            topic,
            partitions = added.count(),
            first,
            "assigned Kafka reply partitions"
        );
    }
    Ok(())
}

/// Reads every assigned reply partition and hands each record to its call.
/// Polling the consumer also serves its statistics.
async fn read_replies(consumer: Arc<ReplyConsumer>, waiting: Arc<Mutex<Waiting>>, generation: u64) {
    let _stop = StopReaderOnExit {
        waiting: Arc::clone(&waiting),
        generation,
    };
    loop {
        match consumer.recv().await {
            Ok(msg) => {
                let correlation_id = msg.headers().and_then(|headers| {
                    headers
                        .iter()
                        .find(|h| h.key == CORRELATION_HEADER)
                        .and_then(|h| h.value)
                });
                let payload = msg.payload().unwrap_or_default();
                let delivery = lock(&waiting).deliver(correlation_id, payload);
                let reason = match delivery {
                    Delivery::Delivered => continue,
                    Delivery::Unknown => "unknown_correlation_id",
                    Delivery::Missing => "missing_correlation_id",
                };
                metrics::counter!("mcpg_kafka_replies_dropped_total", "reason" => reason)
                    .increment(1);
                debug!(
                    topic = msg.topic(),
                    reason, "dropped a Kafka reply no call waits for"
                );
            }
            // librdkafka reconnects after a non-fatal error, such as one
            // unreachable broker address; ReplyContext fails the waiting
            // calls when no broker stays up.
            Err(KafkaError::MessageConsumption(code)) => {
                warn!(error = %code, "Kafka reply consume error; reading on");
            }
            Err(e) => {
                warn!(error = %e, "Kafka reply reader stopped; the next call starts it again");
                lock(&waiting)
                    .stop_reader(generation, &format!("the Kafka reply reader stopped: {e}"));
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn running() -> Waiting {
        let mut w = Waiting::default();
        w.start_reader();
        w
    }

    fn waiter(w: &mut Waiting, id: &str) -> oneshot::Receiver<Result<Vec<u8>, BackendError>> {
        let (tx, rx) = oneshot::channel();
        w.register(id, tx).unwrap();
        rx
    }

    #[test]
    fn a_reply_goes_only_to_the_call_with_its_correlation_id() {
        let mut w = running();
        let mut a = waiter(&mut w, "a");
        let mut b = waiter(&mut w, "b");
        assert_eq!(w.deliver(Some(b"b"), b"for b"), Delivery::Delivered);
        assert!(a.try_recv().is_err());
        assert_eq!(b.try_recv().unwrap().unwrap(), b"for b");
        assert_eq!(w.deliver(Some(b"a"), b"for a"), Delivery::Delivered);
        assert_eq!(a.try_recv().unwrap().unwrap(), b"for a");
        assert_eq!(w.len(), 0);
    }

    #[test]
    fn a_reply_with_an_unknown_or_missing_correlation_id_is_dropped() {
        let mut w = running();
        let mut a = waiter(&mut w, "a");
        assert_eq!(w.deliver(Some(b"z"), b"x"), Delivery::Unknown);
        assert_eq!(w.deliver(None, b"x"), Delivery::Missing);
        assert_eq!(w.deliver(Some(&[0xff, 0xfe]), b"x"), Delivery::Unknown);
        assert!(a.try_recv().is_err());
        assert_eq!(w.len(), 1);
    }

    #[test]
    fn a_second_reply_for_the_same_call_is_dropped() {
        let mut w = running();
        let _a = waiter(&mut w, "a");
        assert_eq!(w.deliver(Some(b"a"), b"1"), Delivery::Delivered);
        assert_eq!(w.deliver(Some(b"a"), b"2"), Delivery::Unknown);
    }

    #[test]
    fn the_number_of_waiting_calls_is_limited() {
        let mut w = running();
        let mut keep = Vec::new();
        for i in 0..MAX_WAITING_CALLS {
            keep.push(waiter(&mut w, &i.to_string()));
        }
        let (tx, _rx) = oneshot::channel();
        assert!(matches!(
            w.register("one-more", tx),
            Err(BackendError::Transport { .. })
        ));
    }

    #[test]
    fn a_call_that_ends_leaves_the_table() {
        let waiting = Arc::new(Mutex::new(running()));
        let _rx = waiter(&mut lock(&waiting), "a");
        drop(WaitingEntry {
            waiting: Arc::clone(&waiting),
            correlation_id: "a".into(),
        });
        assert_eq!(lock(&waiting).len(), 0);
    }

    #[test]
    fn a_stopped_reader_fails_every_waiting_call_and_takes_no_new_one() {
        let waiting = Arc::new(Mutex::new(Waiting::default()));
        let generation = lock(&waiting).start_reader();
        let mut a = waiter(&mut lock(&waiting), "a");
        let mut b = waiter(&mut lock(&waiting), "b");
        drop(StopReaderOnExit {
            waiting: Arc::clone(&waiting),
            generation,
        });
        for rx in [&mut a, &mut b] {
            let err = rx.try_recv().unwrap().unwrap_err();
            assert!(err.to_string().contains("reply reader stopped"), "{err}");
        }
        assert_eq!(lock(&waiting).len(), 0);
        let (tx, _rx) = oneshot::channel();
        assert!(lock(&waiting).register("c", tx).is_err());
    }

    #[test]
    fn an_old_reader_that_ends_late_leaves_the_new_reader_alone() {
        let mut w = Waiting::default();
        let old = w.start_reader();
        w.start_reader();
        let mut a = waiter(&mut w, "a");
        w.stop_reader(old, "old reader");
        assert!(a.try_recv().is_err());
        assert_eq!(w.len(), 1);
    }

    #[tokio::test]
    async fn the_consumer_exists_only_from_the_first_call() {
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", "127.0.0.1:1")
            .set("group.id", "unit");
        let router = ReplyRouter::new(&config);
        assert!(!router.has_consumer());
        router.start().expect("consumer");
        assert!(router.has_consumer());
        assert!(lock(&router.waiting).running);
    }
}
