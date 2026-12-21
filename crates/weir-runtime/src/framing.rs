//! Bounded line framing.
//!
//! Turns a byte stream into numbered lines without ever holding more than
//! `max_line_bytes` of one line in memory, so a client that never sends a newline
//! cannot exhaust memory. The rules are in `docs/SEMANTICS.md` §1.
//!
//! [`LineAssembler`] is a pure state machine fed with byte chunks. Both the blocking
//! file reader ([`LineReader`]) and the async TCP reader drive the same assembler, so
//! the two sources frame lines identically.

use std::io::{self, BufRead};

/// One framed line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Line {
    /// 1-based line number.
    pub number: u64,
    /// Byte offset of the line's first byte.
    pub offset: u64,
    /// The line without its LF and without one trailing CR. If `too_long`, only the
    /// first `max_line_bytes` bytes are kept (a trailing CR is not removed).
    pub bytes: Vec<u8>,
    /// The line was longer than `max_line_bytes`.
    pub too_long: bool,
}

/// Incremental line framing over chunks of bytes.
#[derive(Debug, Clone)]
pub struct LineAssembler {
    max_line_bytes: usize,
    bytes: Vec<u8>,
    too_long: bool,
    in_line: bool,
    line_offset: u64,
    offset: u64,
    next_number: u64,
}

impl LineAssembler {
    pub fn new(max_line_bytes: usize) -> Self {
        Self {
            max_line_bytes,
            bytes: Vec::new(),
            too_long: false,
            in_line: false,
            line_offset: 0,
            offset: 0,
            next_number: 1,
        }
    }

    /// Feeds a non-empty chunk. Returns how many bytes were consumed, and the completed
    /// line if a LF was found. Call again with the unconsumed rest.
    pub fn feed(&mut self, chunk: &[u8]) -> (usize, Option<Line>) {
        if chunk.is_empty() {
            return (0, None);
        }
        if !self.in_line {
            self.in_line = true;
            self.line_offset = self.offset;
        }
        let newline = chunk.iter().position(|&b| b == b'\n');
        let content = &chunk[..newline.unwrap_or(chunk.len())];
        self.append(content);
        let consumed = newline.map_or(chunk.len(), |i| i + 1);
        self.offset += consumed as u64;
        let line = newline.map(|_| self.complete());
        (consumed, line)
    }

    /// Ends the input. Returns the last line if it was not terminated by a LF.
    pub fn finish(&mut self) -> Option<Line> {
        self.in_line.then(|| self.complete())
    }

    fn append(&mut self, content: &[u8]) {
        if self.too_long {
            return;
        }
        let room = self.max_line_bytes - self.bytes.len();
        if content.len() > room {
            self.bytes.extend_from_slice(&content[..room]);
            self.too_long = true;
        } else {
            self.bytes.extend_from_slice(content);
        }
    }

    fn complete(&mut self) -> Line {
        let mut bytes = std::mem::take(&mut self.bytes);
        if !self.too_long && bytes.last() == Some(&b'\r') {
            bytes.pop();
        }
        let line = Line {
            number: self.next_number,
            offset: self.line_offset,
            bytes,
            too_long: self.too_long,
        };
        self.next_number += 1;
        self.too_long = false;
        self.in_line = false;
        line
    }
}

/// Blocking line reader over any [`BufRead`], using [`LineAssembler`].
#[derive(Debug)]
pub struct LineReader<R> {
    inner: R,
    assembler: LineAssembler,
}

impl<R: BufRead> LineReader<R> {
    pub fn new(inner: R, max_line_bytes: usize) -> Self {
        Self {
            inner,
            assembler: LineAssembler::new(max_line_bytes),
        }
    }

    /// The next line, or `None` at the end of the input.
    pub fn next_line(&mut self) -> io::Result<Option<Line>> {
        loop {
            let chunk = self.inner.fill_buf()?;
            if chunk.is_empty() {
                return Ok(self.assembler.finish());
            }
            let (consumed, line) = self.assembler.feed(chunk);
            self.inner.consume(consumed);
            if line.is_some() {
                return Ok(line);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(input: &[u8], max: usize) -> Vec<Line> {
        // A tiny buffer forces lines to arrive across several chunks.
        let reader = io::BufReader::with_capacity(3, input);
        let mut lines = LineReader::new(reader, max);
        let mut out = Vec::new();
        while let Ok(Some(line)) = lines.next_line() {
            out.push(line);
        }
        out
    }

    fn texts(lines: &[Line]) -> Vec<(u64, u64, &[u8], bool)> {
        lines
            .iter()
            .map(|l| (l.number, l.offset, l.bytes.as_slice(), l.too_long))
            .collect()
    }

    #[test]
    fn splits_on_lf_and_strips_one_cr() {
        let lines = frame(b"ab\r\ncd\n\nlast", 100);
        assert_eq!(
            texts(&lines),
            vec![
                (1, 0, &b"ab"[..], false),
                (2, 4, &b"cd"[..], false),
                (3, 7, &b""[..], false),
                (4, 8, &b"last"[..], false),
            ]
        );
    }

    #[test]
    fn final_lf_does_not_create_an_empty_line() {
        assert_eq!(frame(b"a\n", 100).len(), 1);
        assert!(frame(b"", 100).is_empty());
    }

    #[test]
    fn too_long_counts_the_cr_and_keeps_a_bounded_prefix() {
        // "abc\r" is exactly 4 bytes: within the limit, so the CR is then stripped.
        let lines = frame(b"abc\r\nabcd\nab\n", 4);
        assert_eq!(
            texts(&lines),
            vec![
                (1, 0, &b"abc"[..], false),
                (2, 5, &b"abcd"[..], false),
                (3, 10, &b"ab"[..], false),
            ]
        );
        let lines = frame(b"abcd\r\nx\n", 4);
        assert_eq!(texts(&lines)[0], (1, 0, &b"abcd"[..], true));
        assert_eq!(texts(&lines)[1], (2, 6, &b"x"[..], false));
    }
}
