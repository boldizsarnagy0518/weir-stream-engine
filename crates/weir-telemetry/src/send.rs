//! `weir send`: replays a file over TCP, optionally at a fixed rate.

use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::net::TcpStream;
use std::path::Path;
use std::time::{Duration, Instant};

/// Sends every line of `path` to `addr`. With `rate_per_s`, lines are paced; a slow
/// receiver still blocks the writes, because TCP backpressure applies either way.
/// Returns the number of lines sent.
pub fn send_file(path: &Path, addr: &str, rate_per_s: Option<u64>) -> io::Result<u64> {
    let file = File::open(path)
        .map_err(|e| io::Error::new(e.kind(), format!("cannot open {}: {e}", path.display())))?;
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let stream = TcpStream::connect(addr)
        .map_err(|e| io::Error::new(e.kind(), format!("cannot connect to {addr}: {e}")))?;
    let mut writer = BufWriter::with_capacity(64 * 1024, stream);

    let start = Instant::now();
    let mut line = Vec::new();
    let mut sent = 0u64;
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            break;
        }
        if let Some(rate) = rate_per_s.filter(|&r| r > 0) {
            let due = start + Duration::from_nanos(sent.saturating_mul(1_000_000_000) / rate);
            let now = Instant::now();
            if due > now {
                writer.flush()?;
                std::thread::sleep(due - now);
            }
        }
        writer.write_all(&line)?;
        sent += 1;
    }
    writer.flush()?;
    Ok(sent)
}
