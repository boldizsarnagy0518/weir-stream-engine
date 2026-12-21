//! Bounded edges between stages.
//!
//! An edge is a bounded channel plus a backpressure policy plus metrics. Its capacity,
//! counted in **messages** (batches), acts like Flink's network credits: when the
//! consumer falls behind, the channel fills, and the producer either waits (`Block`) or
//! discards the newest batch (`DropNewest`). Waiting is what propagates backpressure
//! upstream, all the way to a TCP client (ADR 0005).
//!
//! The channel is `tokio::sync::mpsc` because it works from both sides of the
//! async/sync boundary: async producers `send().await`, threads use the blocking calls.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use serde::Serialize;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

use crate::Message;

/// What a producer does when the edge is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backpressure {
    /// Wait until there is room. Lossless.
    Block,
    /// Discard the batch and count it. Chooses freshness over completeness, and breaks
    /// at-least-once delivery. Control messages are never dropped.
    DropNewest,
}

/// The consumer has gone away; nothing more can be sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Disconnected;

impl std::fmt::Display for Disconnected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the downstream stage has stopped")
    }
}

impl std::error::Error for Disconnected {}

/// Live counters for one edge. Updated with `Relaxed` atomics: they are statistics,
/// read after the run or by a monitor, never used to synchronise anything.
#[derive(Debug)]
pub struct EdgeMetrics {
    name: String,
    capacity: usize,
    messages_sent: AtomicU64,
    records_sent: AtomicU64,
    records_dropped: AtomicU64,
    full_events: AtomicU64,
    blocked_ns: AtomicU64,
    max_depth: AtomicUsize,
}

/// A point-in-time copy of [`EdgeMetrics`].
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct EdgeStats {
    pub name: String,
    pub capacity_messages: usize,
    pub messages_sent: u64,
    pub records_sent: u64,
    pub records_dropped: u64,
    /// How often a producer found the edge full.
    pub full_events: u64,
    /// Total time producers spent waiting for room.
    pub blocked_ms: f64,
    /// Largest observed queue depth, in messages.
    pub max_depth_messages: usize,
}

impl EdgeMetrics {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn records_dropped(&self) -> u64 {
        self.records_dropped.load(Ordering::Relaxed)
    }

    pub fn snapshot(&self) -> EdgeStats {
        EdgeStats {
            name: self.name.clone(),
            capacity_messages: self.capacity,
            messages_sent: self.messages_sent.load(Ordering::Relaxed),
            records_sent: self.records_sent.load(Ordering::Relaxed),
            records_dropped: self.records_dropped.load(Ordering::Relaxed),
            full_events: self.full_events.load(Ordering::Relaxed),
            blocked_ms: self.blocked_ns.load(Ordering::Relaxed) as f64 / 1e6,
            max_depth_messages: self.max_depth.load(Ordering::Relaxed),
        }
    }
}

/// Creates an edge holding at most `capacity` messages (`capacity` ≥ 1).
pub fn edge<T>(
    name: &str,
    capacity: usize,
    policy: Backpressure,
) -> (EdgeSender<T>, EdgeReceiver<T>) {
    let capacity = capacity.max(1);
    let (tx, rx) = mpsc::channel(capacity);
    let metrics = Arc::new(EdgeMetrics {
        name: name.to_string(),
        capacity,
        messages_sent: AtomicU64::new(0),
        records_sent: AtomicU64::new(0),
        records_dropped: AtomicU64::new(0),
        full_events: AtomicU64::new(0),
        blocked_ns: AtomicU64::new(0),
        max_depth: AtomicUsize::new(0),
    });
    (
        EdgeSender {
            tx,
            policy,
            metrics: Arc::clone(&metrics),
        },
        EdgeReceiver { rx, metrics },
    )
}

/// The producing end of an edge. Clone it to give several producers (for example TCP
/// connections) the same edge.
#[derive(Debug)]
pub struct EdgeSender<T> {
    tx: mpsc::Sender<Message<T>>,
    policy: Backpressure,
    metrics: Arc<EdgeMetrics>,
}

impl<T> Clone for EdgeSender<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            policy: self.policy,
            metrics: Arc::clone(&self.metrics),
        }
    }
}

/// Whether a batch was delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    Sent,
    /// Discarded under [`Backpressure::DropNewest`]; carries the number of records.
    Dropped(usize),
}

impl<T> EdgeSender<T> {
    pub fn metrics(&self) -> Arc<EdgeMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Sends from a plain thread. Must not be called from inside an async task.
    pub fn send_blocking(&self, message: Message<T>) -> Result<Delivery, Disconnected> {
        let records = message.record_count();
        let droppable = !message.is_control() && self.policy == Backpressure::DropNewest;
        match self.tx.try_send(message) {
            Ok(()) => {
                self.on_sent(records);
                Ok(Delivery::Sent)
            }
            Err(TrySendError::Closed(_)) => Err(Disconnected),
            Err(TrySendError::Full(message)) => {
                self.metrics.full_events.fetch_add(1, Ordering::Relaxed);
                if droppable {
                    return Ok(self.on_dropped(records));
                }
                let started = Instant::now();
                let result = self.tx.blocking_send(message);
                self.on_blocked(started);
                result.map_err(|_| Disconnected)?;
                self.on_sent(records);
                Ok(Delivery::Sent)
            }
        }
    }

    /// Sends from an async task. While the edge is full under `Block`, the task waits
    /// here — which is exactly how a slow pipeline stops a TCP connection from reading.
    pub async fn send(&self, message: Message<T>) -> Result<Delivery, Disconnected> {
        let records = message.record_count();
        let droppable = !message.is_control() && self.policy == Backpressure::DropNewest;
        match self.tx.try_send(message) {
            Ok(()) => {
                self.on_sent(records);
                Ok(Delivery::Sent)
            }
            Err(TrySendError::Closed(_)) => Err(Disconnected),
            Err(TrySendError::Full(message)) => {
                self.metrics.full_events.fetch_add(1, Ordering::Relaxed);
                if droppable {
                    return Ok(self.on_dropped(records));
                }
                let started = Instant::now();
                let result = self.tx.send(message).await;
                self.on_blocked(started);
                result.map_err(|_| Disconnected)?;
                self.on_sent(records);
                Ok(Delivery::Sent)
            }
        }
    }

    fn on_sent(&self, records: usize) {
        self.metrics.messages_sent.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .records_sent
            .fetch_add(records as u64, Ordering::Relaxed);
        let depth = self.tx.max_capacity() - self.tx.capacity();
        self.metrics.max_depth.fetch_max(depth, Ordering::Relaxed);
    }

    fn on_dropped(&self, records: usize) -> Delivery {
        self.metrics
            .records_dropped
            .fetch_add(records as u64, Ordering::Relaxed);
        Delivery::Dropped(records)
    }

    fn on_blocked(&self, started: Instant) {
        let waited = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.metrics.blocked_ns.fetch_add(waited, Ordering::Relaxed);
    }
}

/// The consuming end of an edge. There is exactly one consumer per edge.
#[derive(Debug)]
pub struct EdgeReceiver<T> {
    rx: mpsc::Receiver<Message<T>>,
    metrics: Arc<EdgeMetrics>,
}

impl<T> EdgeReceiver<T> {
    pub fn metrics(&self) -> Arc<EdgeMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Waits for the next message. `None` means every sender is gone *without* sending
    /// `EndOfStream`, which only happens when an upstream stage failed.
    pub fn recv_blocking(&mut self) -> Option<Message<T>> {
        self.rx.blocking_recv()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_policy_waits_and_counts_blocked_time() {
        let (tx, mut rx) = edge::<u32>("test", 1, Backpressure::Block);
        assert_eq!(tx.send_blocking(Message::Data(vec![1])), Ok(Delivery::Sent));
        let producer = std::thread::spawn(move || {
            // The edge is full: this waits until the consumer takes the first batch.
            let delivery = tx.send_blocking(Message::Data(vec![2, 3]));
            (delivery, tx.metrics().snapshot())
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(matches!(rx.recv_blocking(), Some(Message::Data(b)) if b == vec![1]));
        let (delivery, stats) = match producer.join() {
            Ok(result) => result,
            Err(_) => panic!("producer panicked"),
        };
        assert_eq!(delivery, Ok(Delivery::Sent));
        assert_eq!(stats.records_sent, 3);
        assert_eq!(stats.full_events, 1);
        assert!(stats.blocked_ms > 0.0);
    }

    #[test]
    fn drop_newest_discards_data_but_never_control() {
        let (tx, mut rx) = edge::<u32>("test", 1, Backpressure::DropNewest);
        assert_eq!(tx.send_blocking(Message::Data(vec![1])), Ok(Delivery::Sent));
        assert_eq!(
            tx.send_blocking(Message::Data(vec![2, 3])),
            Ok(Delivery::Dropped(2))
        );
        let metrics = tx.metrics();
        let producer = std::thread::spawn(move || tx.send_blocking(Message::EndOfStream));
        assert!(matches!(rx.recv_blocking(), Some(Message::Data(_))));
        assert!(matches!(rx.recv_blocking(), Some(Message::EndOfStream)));
        assert!(matches!(producer.join(), Ok(Ok(Delivery::Sent))));
        assert_eq!(metrics.records_dropped(), 2);
    }

    #[test]
    fn closed_receiver_is_reported() {
        let (tx, rx) = edge::<u32>("test", 1, Backpressure::Block);
        drop(rx);
        assert_eq!(tx.send_blocking(Message::EndOfStream), Err(Disconnected));
    }
}
