//! The run's exit code. `RunError` carries one variant per code; `Shutdown` carries the signal
//! that stops a run.

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

/// A failed run, tagged with what a caller should do about it.
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    /// Nothing durable landed, so re-running the task is the retry.
    #[error(transparent)]
    Fatal(#[from] anyhow::Error),
    /// A destination committed and something else failed, so the retry is a repair.
    #[error("{0}")]
    Partial(String),
    /// A signal stopped the run early. Holds the signal number.
    #[error("shut down by signal {0}")]
    Cancelled(u8),
}

impl RunError {
    /// The process exit code for this failure.
    pub fn code(&self) -> u8 {
        match self {
            RunError::Fatal(_) => 1,
            RunError::Partial(_) => 3,
            RunError::Cancelled(signal) => 128 + signal,
        }
    }
}

/// A shutdown request from a signal. The listener stores `signal` before it sets `requested`.
#[derive(Debug, Default)]
pub struct Shutdown {
    pub requested: AtomicBool,
    pub signal: AtomicU8,
}

impl Shutdown {
    /// `Cancelled` with the signal number once a shutdown is requested.
    pub fn check(&self) -> Result<(), RunError> {
        match self.requested.load(Ordering::Acquire) {
            true => Err(RunError::Cancelled(self.signal.load(Ordering::Relaxed))),
            false => Ok(()),
        }
    }
}
