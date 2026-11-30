//! The DB writer: one thread, one bounded input queue, one store file. Session threads,
//! the process sampler and self-telemetry all post [`StoreOp`]s here; the writer is the
//! single writer of `storage.duckdb` (`docs/architecture.md` §4.1), and therefore the
//! only safe reader while the host runs — the `mrwolf watch` storage panel posts
//! [`StoreOp::Query`] and gets its answer between writes (DuckDB allows one writer or
//! many readers, never both).
//!
//! The queue is a bounded `sync_channel`: a full queue blocks the producers, which is
//! the backpressure point (D13). Points and events accumulate in batch buffers — cleared
//! after every flush, so they hold steady-state capacity — and land in storage on the
//! flush interval. Shutdown is drain-based: the host drops every sender, the writer
//! empties what is left, flushes once more, and returns itself for inspection.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::time::{Duration, Instant};

use wolf_contract::{Event, Point, SeriesDescriptor, SeriesId, TargetId, Timestamp};
use wolf_storage::{Storage, TargetInfo};

use crate::stats::HostStats;

/// What the upstream threads emit to the writer: storage operations.
#[derive(Debug)]
pub enum StoreOp {
    /// Register a target and its series descriptors (target first — `series.target`
    /// references `targets.id`). Idempotent on both halves, so several threads may
    /// register the same target in any order.
    Register {
        target: TargetId,
        first_seen: Timestamp,
        descriptors: Box<[SeriesDescriptor]>,
    },
    Point(Point),
    Event(Event),
    /// A read the writer runs against its own store: the writer is the single owner of
    /// the store file, so it is the only safe reader while the host runs (the
    /// `mrwolf watch` storage panel posts one of these and renders the reply). Reads see
    /// flushed batches only, not the writer's pending buffers.
    Query(Query),
}

/// One storage read plus the channel for its answer.
#[derive(Debug)]
pub struct Query {
    pub op: QueryOp,
    pub reply: Sender<QueryOutcome>,
}

/// The reads the watch view can ask the writer for.
#[derive(Debug, Clone)]
pub enum QueryOp {
    /// Every target registered in the store.
    Targets,
    /// Events of one target in the range.
    Events {
        target: TargetId,
        range: Range<Timestamp>,
    },
    /// Points of one series in the range.
    Points {
        series: SeriesId,
        range: Range<Timestamp>,
    },
}

/// The answer; errors travel as text — the view only displays them.
pub type QueryOutcome = Result<QueryReply, String>;

/// The data side of a [`QueryOutcome`].
#[derive(Debug)]
pub enum QueryReply {
    Targets(Vec<TargetInfo>),
    Events(Vec<Event>),
    Points(Vec<Point>),
}

impl Query {
    /// Runs the read against the writer's store and sends the outcome. Called on the
    /// writer thread, between data ops (FIFO): a query never reorders writes.
    fn answer(self, store: &impl Storage) {
        let outcome = match &self.op {
            QueryOp::Targets => store.targets().map(QueryReply::Targets),
            QueryOp::Events { target, range } => {
                store.events(target, range.clone()).map(QueryReply::Events)
            }
            QueryOp::Points { series, range } => {
                store.points(*series, range.clone()).map(QueryReply::Points)
            }
        };
        let _ = self.reply.send(outcome.map_err(|error| error.to_string()));
    }
}

/// Writer configuration.
#[derive(Debug, Clone, Copy)]
pub struct WriterConfig {
    /// Batches land in storage this often.
    pub flush_interval: Duration,
}

/// The terminal consumer of the data path: storage operations in, batches out. Generic
/// over the backend so tests use an in-memory store.
#[derive(Debug)]
pub struct Writer<S: Storage> {
    store: S,
    points: Vec<Point>,
    events: Vec<Event>,
    stats: Arc<HostStats>,
    config: WriterConfig,
    next_flush: Instant,
    /// The `mrwolf watch` tap (P1-9): sees every op this writer handles. The writer is
    /// the data path's fan-in point, so one tap covers all of a target's records.
    watch: Option<Arc<crate::watch::Watch>>,
    /// The first fatal (storage) error; set once, read by the host after the writer ends.
    error: Option<crate::Error>,
}

impl<S: Storage> Writer<S> {
    pub fn new(store: S, stats: Arc<HostStats>, config: WriterConfig) -> Self {
        Self {
            store,
            points: Vec::new(),
            events: Vec::new(),
            stats,
            config,
            next_flush: Instant::now() + config.flush_interval,
            watch: None,
            error: None,
        }
    }

    /// Sets the watch tap (none by default, so tests and non-watch runs pay nothing).
    pub fn with_watch(mut self, watch: Option<Arc<crate::watch::Watch>>) -> Self {
        self.watch = watch;
        self
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// The fatal error that stopped the writer, if any.
    pub fn take_error(&mut self) -> Option<crate::Error> {
        self.error.take()
    }

    /// Handles one op: register goes straight to storage, points and events accumulate,
    /// a query is answered in place (FIFO — it sees everything posted before it).
    pub fn handle(&mut self, op: StoreOp) {
        if let Some(watch) = &self.watch {
            watch.tap(&op);
        }
        match op {
            StoreOp::Register {
                target,
                first_seen,
                descriptors,
            } => {
                let result = self
                    .store
                    .register_target(target, first_seen)
                    .and_then(|()| self.store.register_series(&descriptors));
                if let Err(error) = result {
                    self.fail(crate::Error::Storage(error));
                }
            }
            StoreOp::Point(point) => self.points.push(point),
            StoreOp::Event(event) => self.events.push(event),
            StoreOp::Query(query) => query.answer(&self.store),
        }
    }

    /// One flush: both batches to storage. The buffers keep their capacity. A flush
    /// failure is fatal — the writer's purpose is gone.
    pub fn flush(&mut self) -> crate::Result<()> {
        if !self.points.is_empty() {
            self.store.insert_points(&self.points)?;
            self.stats
                .points_written
                .fetch_add(self.points.len() as u64, Ordering::Relaxed);
            self.points.clear();
        }
        if !self.events.is_empty() {
            self.store.insert_events(&self.events)?;
            self.stats
                .events_written
                .fetch_add(self.events.len() as u64, Ordering::Relaxed);
            self.events.clear();
        }
        self.stats.batches.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Records the first fatal error; later ones are secondary fallout of the first.
    fn fail(&mut self, error: crate::Error) {
        if self.error.is_none() {
            self.error = Some(error);
        }
    }

    /// The writer loop: receive ops until every sender is gone (then drain, flush, end),
    /// flushing on the interval. A fatal storage error ends the loop early — remaining
    /// senders get their posts declined when the receiver drops.
    pub fn run(mut self, rx: Receiver<StoreOp>) -> Self {
        loop {
            let timeout = self.next_flush.saturating_duration_since(Instant::now());
            match rx.recv_timeout(timeout) {
                Ok(op) => {
                    self.handle(op);
                    // Coalesce a burst: drain everything already queued without blocking.
                    while let Ok(op) = rx.try_recv() {
                        self.handle(op);
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
            if self.error.is_some() {
                break;
            }
            if Instant::now() >= self.next_flush {
                if let Err(error) = self.flush() {
                    self.fail(error);
                    break;
                }
                self.next_flush = Instant::now() + self.config.flush_interval;
            }
        }
        // Final flush of whatever the drain left; a failure here is reported like any
        // other fatal error.
        if self.error.is_none() {
            if let Err(error) = self.flush() {
                self.fail(error);
            }
        }
        self
    }
}
