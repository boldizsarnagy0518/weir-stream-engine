//! Stage threads.

use std::any::Any;
use std::fmt;
use std::io;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

/// A running stage: one named OS thread that returns a result when it finishes.
#[derive(Debug)]
pub struct StageHandle<R> {
    name: String,
    handle: JoinHandle<R>,
}

/// Why a stage did not return its result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JoinError {
    /// The stage's thread panicked. A panic is a bug, never a data problem: bad input
    /// is turned into dead letters, not panics.
    Panicked { stage: String, message: String },
    /// The stage did not finish before the shutdown deadline.
    TimedOut { stage: String },
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JoinError::Panicked { stage, message } => {
                write!(f, "stage `{stage}` panicked: {message}")
            }
            JoinError::TimedOut { stage } => {
                write!(
                    f,
                    "stage `{stage}` did not finish before the shutdown deadline"
                )
            }
        }
    }
}

impl std::error::Error for JoinError {}

/// Starts `body` on a new thread named `weir-<name>`.
pub fn spawn_stage<R, F>(name: &str, body: F) -> io::Result<StageHandle<R>>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let handle = thread::Builder::new()
        .name(format!("weir-{name}"))
        .spawn(body)?;
    Ok(StageHandle {
        name: name.to_string(),
        handle,
    })
}

/// Like [`spawn_stage`], but cancels `on_failure` as soon as the stage returns an error
/// or panics.
///
/// A pipeline passes the token its source watches. A stage that fails drops its
/// channels, so the stages next to it notice when they next send or receive. A source
/// that is waiting for input does neither: a quiet TCP listener would keep the run
/// alive, with nothing to read, until a client sent another line. Cancelling the token
/// stops it at once.
pub fn spawn_stage_cancel_on_failure<T, E, F>(
    name: &str,
    on_failure: CancellationToken,
    body: F,
) -> io::Result<StageHandle<Result<T, E>>>
where
    F: FnOnce() -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
{
    spawn_stage(name, move || {
        // Dropped at the end of this closure, including while a panic unwinds.
        let guard = CancelOnDrop(Some(on_failure));
        let result = body();
        if result.is_ok() {
            guard.disarm();
        }
        result
    })
}

/// Cancels its token when dropped, unless [`CancelOnDrop::disarm`] took the token first.
struct CancelOnDrop(Option<CancellationToken>);

impl CancelOnDrop {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(token) = self.0.take() {
            token.cancel();
        }
    }
}

impl<R> StageHandle<R> {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Waits for the stage to finish.
    pub fn join(self) -> Result<R, JoinError> {
        let stage = self.name;
        self.handle.join().map_err(|payload| JoinError::Panicked {
            stage,
            message: panic_message(payload.as_ref()),
        })
    }

    /// Waits for the stage, but not beyond `deadline`. A thread cannot be killed, so a
    /// stage that times out keeps running; the caller is expected to exit the process.
    pub fn join_until(self, deadline: Instant) -> Result<R, JoinError> {
        while !self.handle.is_finished() {
            if Instant::now() >= deadline {
                return Err(JoinError::TimedOut { stage: self.name });
            }
            thread::sleep(Duration::from_millis(5));
        }
        self.join()
    }
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "unknown panic payload".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn returns_the_result() {
        let stage = spawn_stage("ok", || 7);
        assert!(matches!(stage.map(StageHandle::join), Ok(Ok(7))));
    }

    #[test]
    fn reports_a_panic_with_its_message() {
        let stage = spawn_stage("boom", || -> u8 { panic!("bad state") });
        match stage.map(StageHandle::join) {
            Ok(Err(JoinError::Panicked { stage, message })) => {
                assert_eq!(stage, "boom");
                assert_eq!(message, "bad state");
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn a_failing_stage_cancels_the_token() {
        let token = CancellationToken::new();
        let stage = spawn_stage_cancel_on_failure("fails", token.clone(), || Err::<(), _>("io"));
        assert!(matches!(stage.map(StageHandle::join), Ok(Ok(Err("io")))));
        assert!(token.is_cancelled());
    }

    #[test]
    fn a_panicking_stage_cancels_the_token() {
        let token = CancellationToken::new();
        let stage = spawn_stage_cancel_on_failure("boom", token.clone(), || -> Result<(), ()> {
            panic!("bad state")
        });
        assert!(matches!(
            stage.map(StageHandle::join),
            Ok(Err(JoinError::Panicked { .. }))
        ));
        assert!(token.is_cancelled());
    }

    #[test]
    fn a_successful_stage_leaves_the_token_alone() {
        let token = CancellationToken::new();
        let stage = spawn_stage_cancel_on_failure("ok", token.clone(), || Ok::<_, ()>(7));
        assert!(matches!(stage.map(StageHandle::join), Ok(Ok(Ok(7)))));
        assert!(!token.is_cancelled());
    }

    #[test]
    fn times_out() {
        let stage = spawn_stage("slow", || thread::sleep(Duration::from_millis(300)));
        let deadline = Instant::now() + Duration::from_millis(20);
        assert!(matches!(
            stage.map(|s| s.join_until(deadline)),
            Ok(Err(JoinError::TimedOut { .. }))
        ));
    }
}
