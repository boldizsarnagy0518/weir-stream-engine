use weir_core::EventTime;

/// What travels on an edge between two stages.
///
/// Data and control share the same bounded channel ("in-band"), so a stage always sees
/// them in the order they were sent: a watermark can never overtake the records that
/// came before it, and `EndOfStream` always arrives after the last record.
#[derive(Debug)]
pub enum Message<T> {
    /// A micro-batch of records. Batching amortises the per-message channel cost.
    Data(Vec<T>),
    /// "All events with `event_time < W` have arrived."
    Watermark(EventTime),
    /// No more messages will follow: flush, forward, and finish.
    EndOfStream,
}

impl<T> Message<T> {
    /// Number of records carried: the batch length for `Data`, 0 for control messages.
    pub fn record_count(&self) -> usize {
        match self {
            Message::Data(batch) => batch.len(),
            Message::Watermark(_) | Message::EndOfStream => 0,
        }
    }

    /// Whether this is a control message. Control messages are never dropped.
    pub fn is_control(&self) -> bool {
        !matches!(self, Message::Data(_))
    }
}
