//! The TCP source: newline-delimited records over plain TCP.
//!
//! This is the only async code in Weir. A small single-threaded Tokio runtime accepts
//! connections and reads them; every complete line is sent into the pipeline's first
//! edge with `send().await`. When the pipeline is slow and the edge is full, that await
//! suspends the connection task, the task stops reading its socket, the kernel's
//! receive buffer fills, the TCP window closes, and the client's writes block. That is
//! end-to-end backpressure without any extra protocol.
//!
//! Delivery: lines are acknowledged to nobody. A line the engine had not finished
//! reading when it stopped is lost, so network input is at-most-once (GUARANTEES.md).

use std::net::SocketAddr;
use std::sync::Arc;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::{
    Clock, Disconnected, EdgeSender, LineAssembler, Message, Position, RawLine, SourceError,
    SourceReport,
};

/// Settings for [`run_tcp_source`].
#[derive(Debug, Clone)]
pub struct TcpSourceOptions {
    /// Address to listen on, for example `127.0.0.1:7878`. Port 0 picks a free port.
    pub listen: String,
    /// Connections beyond this are closed immediately and counted as rejected.
    pub max_connections: usize,
    pub max_line_bytes: usize,
    pub batch_max_records: usize,
    pub clock: Clock,
    /// Stop after this many connections have closed. Useful for tests and demos.
    pub exit_after_connections: Option<u64>,
    /// Cancel on Ctrl-C (SIGINT on Unix, console Ctrl-C on Windows).
    pub handle_ctrl_c: bool,
}

/// Serves TCP connections until `cancel` is cancelled (or the configured number of
/// connections has closed), then sends `EndOfStream`.
///
/// `on_bound` is called once with the actual listening address.
pub fn run_tcp_source(
    options: &TcpSourceOptions,
    out: &EdgeSender<RawLine>,
    cancel: &CancellationToken,
    on_bound: impl FnOnce(SocketAddr),
) -> Result<SourceReport, SourceError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| SourceError::io("cannot start the async runtime", e))?;
    runtime.block_on(serve(options, out, cancel, on_bound))
}

async fn serve(
    options: &TcpSourceOptions,
    out: &EdgeSender<RawLine>,
    cancel: &CancellationToken,
    on_bound: impl FnOnce(SocketAddr),
) -> Result<SourceReport, SourceError> {
    let listener = TcpListener::bind(&options.listen)
        .await
        .map_err(|e| SourceError::io(format!("cannot listen on {}", options.listen), e))?;
    let local = listener
        .local_addr()
        .map_err(|e| SourceError::io("cannot read the listening address", e))?;
    on_bound(local);

    if options.handle_ctrl_c {
        let token = cancel.clone();
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                token.cancel();
            }
        });
    }

    let permits = Arc::new(Semaphore::new(options.max_connections.max(1)));
    let mut connections: JoinSet<Result<u64, Disconnected>> = JoinSet::new();
    let mut report = SourceReport::default();
    let mut closed = 0u64;

    loop {
        tokio::select! {
            () = cancel.cancelled() => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, _peer)) => match Arc::clone(&permits).try_acquire_owned() {
                    Ok(permit) => {
                        report.connections_accepted += 1;
                        let reader = ConnectionReader {
                            conn: report.connections_accepted,
                            max_line_bytes: options.max_line_bytes,
                            batch_max_records: options.batch_max_records.max(1),
                            clock: options.clock,
                        };
                        connections.spawn(reader.run(stream, permit, out.clone(), cancel.clone()));
                    }
                    Err(_) => {
                        report.connections_rejected += 1;
                        drop(stream);
                    }
                },
                // Accept can fail transiently (for example, too many open files).
                // Back off briefly and keep serving.
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
            },
            Some(joined) = connections.join_next(), if !connections.is_empty() => {
                report.lines += lines_of(joined)?;
                closed += 1;
                if options.exit_after_connections.is_some_and(|n| closed >= n) {
                    break;
                }
            }
        }
    }

    // Stop accepting, ask the remaining connections to stop reading, and wait for them
    // to flush the lines they have already framed.
    drop(listener);
    cancel.cancel();
    while let Some(joined) = connections.join_next().await {
        report.lines += lines_of(joined)?;
    }
    out.send(Message::EndOfStream)
        .await
        .map_err(|_| SourceError::Disconnected)?;
    report.records_dropped = out.metrics().records_dropped();
    Ok(report)
}

fn lines_of(
    joined: Result<Result<u64, Disconnected>, tokio::task::JoinError>,
) -> Result<u64, SourceError> {
    match joined {
        Ok(Ok(lines)) => Ok(lines),
        Ok(Err(Disconnected)) => Err(SourceError::Disconnected),
        // A connection task panicked: a bug in this module. Surface it.
        Err(e) => Err(SourceError::io(
            "a connection task failed",
            std::io::Error::other(e.to_string()),
        )),
    }
}

/// Reads one connection.
struct ConnectionReader {
    conn: u64,
    max_line_bytes: usize,
    batch_max_records: usize,
    clock: Clock,
}

impl ConnectionReader {
    /// Returns the number of lines framed on this connection.
    async fn run(
        self,
        stream: TcpStream,
        _permit: OwnedSemaphorePermit,
        out: EdgeSender<RawLine>,
        cancel: CancellationToken,
    ) -> Result<u64, Disconnected> {
        let mut reader = BufReader::with_capacity(64 * 1024, stream);
        let mut assembler = LineAssembler::new(self.max_line_bytes);
        let mut batch = Vec::with_capacity(self.batch_max_records);
        let mut lines = 0u64;

        loop {
            // `fill_buf` is cancel-safe: if cancellation wins, no bytes are consumed.
            // Sending is deliberately *not* inside a select: dropping a pending send
            // would silently lose a batch.
            let chunk = tokio::select! {
                biased;
                () = cancel.cancelled() => break,
                chunk = reader.fill_buf() => match chunk {
                    Ok(chunk) => chunk,
                    Err(_) => break, // connection reset: treat as end of this input
                },
            };
            if chunk.is_empty() {
                if let Some(line) = assembler.finish() {
                    lines += 1;
                    batch.push(self.raw(line));
                }
                break;
            }
            let (consumed, line) = assembler.feed(chunk);
            reader.consume(consumed);
            if let Some(line) = line {
                lines += 1;
                batch.push(self.raw(line));
            }
            // Send when the batch is full, or when nothing more is buffered right now,
            // so lines from a quiet client are not held back waiting for a full batch.
            let idle = reader.buffer().is_empty();
            if batch.len() >= self.batch_max_records || (idle && !batch.is_empty()) {
                let full =
                    std::mem::replace(&mut batch, Vec::with_capacity(self.batch_max_records));
                out.send(Message::Data(full)).await?;
            }
        }
        if !batch.is_empty() {
            out.send(Message::Data(batch)).await?;
        }
        Ok(lines)
    }

    fn raw(&self, line: crate::Line) -> RawLine {
        let position = Position::Tcp {
            conn: self.conn,
            line: line.number,
        };
        RawLine::from_line(position, line, self.clock)
    }
}
