use std::{collections::HashMap, future::Future, time::Duration};

use async_nats::jetstream::{
    AckKind,
    consumer::{AckPolicy, Config as ConsumerConfig, PullConsumer},
    message::Acker,
};
use chrono::Utc;
use futures::{StreamExt, stream::FuturesUnordered};
use snafu::ResultExt;
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, Interval, MissedTickBehavior},
};
use vector_lib::internal_event::{emit, register};
use vector_lib::{
    EstimatedJsonEncodedSizeOf,
    codecs::{DecoderFramedRead, decoding::StreamDecodingError},
    config::{LegacyKey, LogNamespace},
    event::{BatchNotifier, BatchStatus, BatchStatusReceiver, EventFinalizer, EventStatus},
    internal_event::{
        ByteSize, BytesReceived, CountByteSize, EventsReceived, EventsReceivedHandle,
        InternalEventHandle as _, Protocol,
    },
    lookup::owned_value_path,
};

use crate::{
    SourceSender,
    codecs::Decoder,
    common::backoff::ExponentialBackoff,
    event::Event,
    internal_events::StreamClosedError,
    shutdown::ShutdownSignal,
    sources::nats::config::{
        BuildError, ConsumerSnafu, InvalidAckPolicySnafu, JetStreamConfig, MessagesSnafu,
        NatsSourceConfig, SUBJECT_KEY, StreamSnafu, SubscribeSnafu,
    },
};

/// The outcome of processing a single NATS message.
pub(super) enum ProcessingStatus {
    /// The message payload was fully decoded and sent downstream.
    Success,
    /// A non-recoverable error occurred while decoding the payload.
    Failed,
    /// The downstream channel is closed, and the source should shut down.
    ChannelClosed(vector_lib::source_sender::SendError),
}

/// Processes a single NATS message, sending decoded events downstream.
///
/// This function contains the common logic for both Core and JetStream NATS.
///
/// When `batch` is set, every event carries it, so its receiver resolves once all of the
/// message's events are finalized downstream.
pub(super) async fn process_message(
    msg: &async_nats::Message,
    config: &NatsSourceConfig,
    decoder: &Decoder,
    log_namespace: LogNamespace,
    out: &mut SourceSender,
    events_received: &EventsReceivedHandle,
    batch: Option<&BatchNotifier>,
) -> ProcessingStatus {
    let mut framed = DecoderFramedRead::new(msg.payload.as_ref(), decoder.clone());
    let mut success = true;

    while let Some(next) = framed.next().await {
        match next {
            Ok((events, _byte_size)) => {
                let count = events.len();
                if count == 0 {
                    continue;
                }

                let byte_size = events.estimated_json_encoded_size_of();
                events_received.emit(CountByteSize(count, byte_size));
                let now = Utc::now();
                let events = events.into_iter().map(|mut event| {
                    if let Event::Log(ref mut log) = event {
                        log_namespace.insert_standard_vector_source_metadata(
                            log,
                            NatsSourceConfig::NAME,
                            now,
                        );
                        let legacy_subject_key_field = config
                            .subject_key_field
                            .path
                            .as_ref()
                            .map(LegacyKey::InsertIfEmpty);
                        log_namespace.insert_source_metadata(
                            NatsSourceConfig::NAME,
                            log,
                            legacy_subject_key_field,
                            &owned_value_path!(SUBJECT_KEY),
                            msg.subject.as_str(),
                        );
                    }
                    match batch {
                        Some(batch) => event.with_batch_notifier(batch),
                        None => event,
                    }
                });

                if let Err(error) = out.send_batch(events).await {
                    emit(StreamClosedError { count });
                    return ProcessingStatus::ChannelClosed(error);
                }
            }
            Err(error) => {
                success = false;
                // Error is logged by `vector_lib::codecs::Decoder`, no further
                // handling is needed here.
                if !error.can_continue() {
                    break;
                }
            }
        }
    }

    if success {
        ProcessingStatus::Success
    } else {
        ProcessingStatus::Failed
    }
}

/// The handle that settles one JetStream message.
///
/// A trait so that `run_ack_task` can be tested without a NATS server.
pub(super) trait AckHandle: Send + 'static {
    /// Tells the server that the message is done.
    fn ack(&self) -> impl Future<Output = Result<(), async_nats::Error>> + Send;
    /// Tells the server that the message is still being worked on, which restarts its ack deadline.
    fn progress(&self) -> impl Future<Output = Result<(), async_nats::Error>> + Send;
}

impl AckHandle for Acker {
    async fn ack(&self) -> Result<(), async_nats::Error> {
        Acker::ack(self).await
    }

    async fn progress(&self) -> Result<(), async_nats::Error> {
        self.ack_with(AckKind::Progress).await
    }
}

/// Settles JetStream messages when end-to-end acknowledgements are enabled.
///
/// Each message arrives with the receiver for the batch status of its events:
///
/// - `Delivered`: the message is acked.
/// - `Errored` or `Rejected`: nothing is sent, so the server redelivers the message when its ack
///   deadline expires, subject to the consumer's `backoff` and `max_deliver`.
///
/// While a message is unsettled, a progress ack is sent twice per ack deadline so that a slow or
/// stalled sink does not cause redelivery (and does not use up `max_deliver`) while Vector still
/// holds the events. `ack_deadline` carries the consumer's current deadline, which changes if the
/// consumer is recreated with different settings.
///
/// This runs as its own task so that acks keep flowing while the source is blocked on downstream
/// backpressure. It returns once `tracked` is closed and every message is settled.
///
/// Assumptions:
/// - The consumer uses `AckPolicy::Explicit`. `create_consumer_stream` enforces this.
/// - The number of unsettled messages is bounded by the consumer's `max_ack_pending`, which is
///   what bounds the channel and the maps here.
pub(super) async fn run_ack_task<A: AckHandle>(
    mut tracked: mpsc::UnboundedReceiver<(A, BatchStatusReceiver)>,
    mut ack_deadline: watch::Receiver<Duration>,
) {
    let mut handles: HashMap<u64, A> = HashMap::new();
    let mut statuses = FuturesUnordered::new();
    let mut next_id: u64 = 0;
    let mut open = true;
    let mut deadline_open = true;
    let mut progress = progress_timer(*ack_deadline.borrow_and_update());

    while open || !handles.is_empty() {
        tokio::select! {
            Some((id, status)) = statuses.next(), if !statuses.is_empty() => {
                if let Some(handle) = handles.remove(&id)
                    && status == BatchStatus::Delivered
                    && let Err(err) = handle.ack().await
                {
                    error!(message = "Failed to acknowledge JetStream message.", %err);
                }
            }

            entry = tracked.recv(), if open => match entry {
                Some((handle, receiver)) => {
                    let id = next_id;
                    next_id += 1;
                    handles.insert(id, handle);
                    statuses.push(async move { (id, receiver.await) });
                }
                None => open = false,
            },

            changed = ack_deadline.changed(), if deadline_open => match changed {
                Ok(()) => progress = progress_timer(*ack_deadline.borrow_and_update()),
                // The source is stopping. Keep the last deadline for the messages still pending.
                Err(_) => deadline_open = false,
            },

            _ = progress.tick(), if !handles.is_empty() => {
                for handle in handles.values() {
                    if let Err(err) = handle.progress().await {
                        warn!(message = "Failed to extend JetStream ack deadline.", %err);
                    }
                }
            }
        }
    }
}

/// A timer that fires twice per ack deadline, which leaves room for one late or lost progress ack.
fn progress_timer(ack_deadline: Duration) -> Interval {
    let period = (ack_deadline / 2).max(Duration::from_millis(1));
    let mut timer = tokio::time::interval_at(Instant::now() + period, period);
    timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
    timer
}

/// The pull loop's side of the ack task.
struct AckTask {
    tracked: mpsc::UnboundedSender<(Acker, BatchStatusReceiver)>,
    ack_deadline: watch::Sender<Duration>,
}

/// The shortest time the server waits for an ack before it redelivers a message.
///
/// A consumer `backoff` list replaces `ack_wait`, one entry per delivery attempt.
fn ack_deadline(consumer: &ConsumerConfig) -> Duration {
    const SERVER_DEFAULT: Duration = Duration::from_secs(30);

    consumer
        .backoff
        .iter()
        .copied()
        .filter(|delay| !delay.is_zero())
        .min()
        .or(Some(consumer.ack_wait).filter(|wait| !wait.is_zero()))
        .unwrap_or(SERVER_DEFAULT)
}

/// Creates the pull stream for the configured consumer and returns it with the consumer's ack
/// deadline.
///
/// With `acknowledgements`, this fails unless the consumer uses `AckPolicy::Explicit`: with
/// `None` an ack means nothing, and with `All` an ack also settles every earlier message,
/// including ones that are not delivered yet.
pub(crate) async fn create_consumer_stream(
    connection: &async_nats::Client,
    js_config: &JetStreamConfig,
    acknowledgements: bool,
) -> Result<(async_nats::jetstream::consumer::pull::Stream, Duration), BuildError> {
    let js = async_nats::jetstream::new(connection.clone());
    let stream = js
        .get_stream(&js_config.stream)
        .await
        .context(StreamSnafu)?;
    let consumer: PullConsumer = stream
        .get_consumer(&js_config.consumer)
        .await
        .context(ConsumerSnafu)?;
    let consumer_config = &consumer.cached_info().config;
    if acknowledgements && consumer_config.ack_policy != AckPolicy::Explicit {
        return InvalidAckPolicySnafu {
            policy: consumer_config.ack_policy,
        }
        .fail();
    }
    let ack_deadline = ack_deadline(consumer_config);
    let messages = consumer
        .stream()
        .max_messages_per_batch(js_config.batch_config.batch)
        .max_bytes_per_batch(js_config.batch_config.max_bytes)
        .messages()
        .await
        .context(MessagesSnafu)?;
    Ok((messages, ack_deadline))
}

/// Runs the JetStream source.
///
/// `ack_deadline` is the consumer's ack deadline when end-to-end acknowledgements are enabled,
/// and `None` when they are not. Without them, a message is acked as soon as its events are
/// handed to the topology.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_nats_jetstream(
    config: NatsSourceConfig,
    connection: async_nats::Client,
    initial_messages: async_nats::jetstream::consumer::pull::Stream,
    ack_deadline: Option<Duration>,
    decoder: Decoder,
    log_namespace: LogNamespace,
    shutdown: ShutdownSignal,
    mut out: SourceSender,
) -> vector_lib::source_sender::SendResult {
    let (acks, ack_task) = match ack_deadline {
        Some(deadline) => {
            let (tracked, tracked_rx) = mpsc::unbounded_channel();
            let (ack_deadline, ack_deadline_rx) = watch::channel(deadline);
            let task = tokio::spawn(run_ack_task::<Acker>(tracked_rx, ack_deadline_rx));
            let acks = AckTask {
                tracked,
                ack_deadline,
            };
            (Some(acks), Some(task))
        }
        None => (None, None),
    };

    let result = pull_jetstream_messages(
        &config,
        &connection,
        initial_messages,
        &decoder,
        log_namespace,
        shutdown,
        &mut out,
        acks.as_ref(),
    )
    .await;

    // Close the output so that events already in the topology can finish, then wait for their
    // messages to be settled. Vector's shutdown deadline bounds this wait.
    drop(out);
    drop(acks);
    if let Some(task) = ack_task
        && let Err(error) = task.await
    {
        error!(message = "JetStream acknowledgement task failed.", %error);
    }

    result
}

#[allow(clippy::too_many_arguments)]
async fn pull_jetstream_messages(
    config: &NatsSourceConfig,
    connection: &async_nats::Client,
    initial_messages: async_nats::jetstream::consumer::pull::Stream,
    decoder: &Decoder,
    log_namespace: LogNamespace,
    mut shutdown: ShutdownSignal,
    out: &mut SourceSender,
    acks: Option<&AckTask>,
) -> vector_lib::source_sender::SendResult {
    let events_received = register(EventsReceived);
    let bytes_received = register(BytesReceived::from(Protocol::TCP));
    let mut backoff = ExponentialBackoff::default().max_delay(std::time::Duration::from_secs(30));

    let js_config = config
        .jetstream
        .as_ref()
        .expect("jetstream config must be present");

    let mut messages = initial_messages;

    loop {
        // `ShutdownSignal` fires once then polls `Pending` forever, so shutdown must be handled here via `select!`, not re-polled afterwards.
        loop {
            tokio::select! {
                biased;

                _ = &mut shutdown => return Ok(()),

                maybe_msg = messages.next() => {
                    match maybe_msg {
                        Some(Ok(msg)) => {
                            backoff.reset();
                            bytes_received.emit(ByteSize(msg.payload.len()));
                            let (msg, acker) = msg.split();

                            // With end-to-end acknowledgements, hand the message to the ack
                            // task before processing it, so that its ack deadline is kept alive
                            // even while `process_message` waits on downstream backpressure.
                            let (batch, acker) = match acks {
                                Some(acks) => {
                                    let (batch, receiver) = BatchNotifier::new_with_receiver();
                                    if acks.tracked.send((acker, receiver)).is_err() {
                                        error!(message = "JetStream acknowledgement task ended; messages will be redelivered.");
                                    }
                                    (Some(batch), None)
                                }
                                None => (None, Some(acker)),
                            };

                            let status = process_message(
                                &msg,
                                config,
                                decoder,
                                log_namespace,
                                out,
                                &events_received,
                                batch.as_ref(),
                            )
                            .await;

                            if !matches!(status, ProcessingStatus::Success)
                                && let Some(batch) = batch
                            {
                                // The message was not fully handed over. Events that are dropped
                                // unsent count as delivered, so fail the batch explicitly: the
                                // message must not be acked, and is redelivered instead.
                                EventFinalizer::new(batch).update_status(EventStatus::Errored);
                            }

                            match status {
                                ProcessingStatus::Success => {
                                    if let Some(acker) = acker
                                        && let Err(err) = acker.ack().await
                                    {
                                        error!(message = "Failed to acknowledge JetStream message.", %err);
                                    }
                                }
                                ProcessingStatus::ChannelClosed(error) => return Err(error),
                                // Do not acknowledge on failure; the message will be redelivered.
                                ProcessingStatus::Failed => {}
                            }
                        }
                        Some(Err(err)) => {
                            warn!(message = "JetStream consumer stream error, recreating.", %err);
                            break;
                        }
                        // The pull stream ended; recover the consumer.
                        None => break,
                    }
                }
            }
        }

        // Reconnect: rebuild the consumer stream with backoff.
        // The durable consumer on the server tracks delivery state,
        // so we pick up where we left off.
        warn!(message = "JetStream pull stream terminated. Recovering consumer...");
        // Drop the failed stream so its background pull task stops issuing pulls and
        // buffering ack-pending deliveries while we back off.
        drop(messages);
        loop {
            let delay = backoff.next().expect("backoff never ends");
            tokio::select! {
                _ = &mut shutdown => return Ok(()),
                () = tokio::time::sleep(delay) => {},
            }

            match create_consumer_stream(connection, js_config, acks.is_some()).await {
                Ok((m, ack_deadline)) => {
                    // The consumer may have been recreated with a different ack deadline.
                    if let Some(acks) = acks {
                        acks.ack_deadline.send_replace(ack_deadline);
                    }
                    // Don't reset backoff on construction; a built stream hasn't pulled
                    // yet. Backoff is reset only after a message is successfully pulled.
                    messages = m;
                    break;
                }
                Err(err) => {
                    warn!(message = "Failed to recreate JetStream consumer stream, retrying.", %err);
                }
            }
        }
    }
}

pub(super) async fn run_nats_core(
    config: NatsSourceConfig,
    _connection: async_nats::Client,
    mut subscriber: async_nats::Subscriber,
    decoder: Decoder,
    log_namespace: LogNamespace,
    mut shutdown: ShutdownSignal,
    mut out: SourceSender,
) -> vector_lib::source_sender::SendResult {
    let events_received = register(EventsReceived);
    let bytes_received = register(BytesReceived::from(Protocol::TCP));

    loop {
        tokio::select! {
            biased;

             _ = &mut shutdown => {
                info!("Shutdown signal received. Draining NATS subscription...");
                if let Err(err) = subscriber.drain().await {
                    error!(message = "Failed to drain NATS subscription.", %err);
                }
            },

            maybe_msg = subscriber.next() => {
                match maybe_msg {
                    Some(msg) => {
                        bytes_received.emit(ByteSize(msg.payload.len()));
                        let status = process_message(
                            &msg,
                            &config,
                            &decoder,
                            log_namespace,
                            &mut out,
                            &events_received,
                            None,
                        )
                        .await;

                        if let ProcessingStatus::ChannelClosed(error) = status {
                            return Err(error);
                        }
                    },
                    None => {
                        // The stream has ended. This happens naturally after a successful
                        // drain or if the connection is lost.
                        break;
                    }
                }
            }
        }
    }

    info!("NATS source drained and shut down gracefully.");
    Ok(())
}

pub(super) async fn create_subscription(
    config: &NatsSourceConfig,
) -> Result<(async_nats::Client, async_nats::Subscriber), BuildError> {
    let nc = config.connect().await?;

    let subscription = match &config.queue {
        None => nc.subscribe(config.subject.clone()).await,
        Some(queue) => {
            nc.queue_subscribe(config.subject.clone(), queue.clone())
                .await
        }
    };

    let subscription = subscription.context(SubscribeSnafu)?;

    Ok((nc, subscription))
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::*;

    #[derive(Clone, Default)]
    struct FakeHandle {
        acks: Arc<AtomicUsize>,
        progress: Arc<AtomicUsize>,
    }

    impl FakeHandle {
        fn acks(&self) -> usize {
            self.acks.load(Ordering::SeqCst)
        }

        fn progress(&self) -> usize {
            self.progress.load(Ordering::SeqCst)
        }
    }

    impl AckHandle for FakeHandle {
        fn ack(&self) -> impl Future<Output = Result<(), async_nats::Error>> + Send {
            self.acks.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(()))
        }

        fn progress(&self) -> impl Future<Output = Result<(), async_nats::Error>> + Send {
            self.progress.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(()))
        }
    }

    const DEADLINE: Duration = Duration::from_secs(20);
    const INTERVAL: Duration = Duration::from_secs(10);

    struct Tracked {
        handle: FakeHandle,
        batch: BatchNotifier,
    }

    impl Tracked {
        /// Finalizes the message's only event with `status`.
        fn finalize(self, status: EventStatus) {
            EventFinalizer::new(self.batch).update_status(status);
        }
    }

    struct TestAckTask {
        tx: mpsc::UnboundedSender<(FakeHandle, BatchStatusReceiver)>,
        deadline: watch::Sender<Duration>,
        task: tokio::task::JoinHandle<()>,
    }

    impl TestAckTask {
        fn start() -> Self {
            let (tx, rx) = mpsc::unbounded_channel();
            let (deadline, deadline_rx) = watch::channel(DEADLINE);
            Self {
                tx,
                deadline,
                task: tokio::spawn(run_ack_task(rx, deadline_rx)),
            }
        }

        fn track(&self) -> Tracked {
            let handle = FakeHandle::default();
            let (batch, receiver) = BatchNotifier::new_with_receiver();
            self.tx.send((handle.clone(), receiver)).unwrap();
            Tracked { handle, batch }
        }
    }

    /// Lets the ack task run until it has nothing left to do at the current (paused) time.
    async fn settle() {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn acks_only_once_delivered() {
        let task = TestAckTask::start();
        let message = task.track();
        let handle = message.handle.clone();

        settle().await;
        assert_eq!(handle.acks(), 0);

        message.finalize(EventStatus::Delivered);
        settle().await;
        assert_eq!(handle.acks(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_ack_failed_delivery() {
        for status in [EventStatus::Errored, EventStatus::Rejected] {
            let task = TestAckTask::start();
            let message = task.track();
            let handle = message.handle.clone();

            message.finalize(status);
            settle().await;
            tokio::time::sleep(INTERVAL * 3).await;

            assert_eq!(handle.acks(), 0, "{status:?}");
            assert_eq!(handle.progress(), 0, "{status:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn extends_deadline_until_settled() {
        let task = TestAckTask::start();
        let slow = task.track();
        let slow_handle = slow.handle.clone();
        let fast = task.track();
        let fast_handle = fast.handle.clone();

        fast.finalize(EventStatus::Delivered);
        settle().await;
        tokio::time::sleep(INTERVAL * 3 + INTERVAL / 2).await;
        assert_eq!(slow_handle.progress(), 3);
        assert_eq!(fast_handle.progress(), 0);

        slow.finalize(EventStatus::Delivered);
        settle().await;
        tokio::time::sleep(INTERVAL * 3).await;
        assert_eq!(slow_handle.progress(), 3);
        assert_eq!(slow_handle.acks(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn follows_a_changed_ack_deadline() {
        let task = TestAckTask::start();
        let message = task.track();
        // The task must be running on the first deadline before it changes.
        settle().await;

        task.deadline.send_replace(DEADLINE / 5);
        settle().await;
        tokio::time::sleep(Duration::from_secs(9)).await;

        // Two per new deadline; the original interval would not have fired yet.
        assert_eq!(message.handle.progress(), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn drains_pending_messages_after_close() {
        let ack_task = TestAckTask::start();
        let message = ack_task.track();
        let handle = message.handle.clone();
        let TestAckTask { tx, deadline, task } = ack_task;
        drop(tx);
        drop(deadline);

        settle().await;
        assert!(!task.is_finished(), "task ended with a message unsettled");

        message.finalize(EventStatus::Delivered);
        task.await.unwrap();
        assert_eq!(handle.acks(), 1);
    }

    #[test]
    fn ack_deadline_is_the_shortest_wait_the_server_uses() {
        let consumer = |ack_wait, backoff: &[u64]| ConsumerConfig {
            ack_wait: Duration::from_secs(ack_wait),
            backoff: backoff.iter().copied().map(Duration::from_secs).collect(),
            ..Default::default()
        };

        assert_eq!(ack_deadline(&consumer(20, &[])), Duration::from_secs(20));
        assert_eq!(
            ack_deadline(&consumer(20, &[5, 2, 60])),
            Duration::from_secs(2)
        );
        assert_eq!(ack_deadline(&consumer(20, &[0])), Duration::from_secs(20));
        assert_eq!(ack_deadline(&consumer(0, &[])), Duration::from_secs(30));
    }
}
