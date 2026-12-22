//! Reads what was logged on the thread of a test.

use std::{
    cell::RefCell,
    io,
    sync::{Arc, Mutex, Once, PoisonError},
};

/// The text that was logged.
type Text = Arc<Mutex<Vec<u8>>>;

thread_local! {
    /// Where the lines of this thread go.
    static SINK: RefCell<Option<Text>> = const { RefCell::new(None) };
}

/// Writes to the sink of the thread, if it has one.
struct ToSink;

impl io::Write for ToSink {
    /// Appends to the sink.
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        SINK.with_borrow(|sink| {
            if let Some(sink) = sink {
                sink.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .extend_from_slice(bytes);
            }
        });
        Ok(bytes.len())
    }

    /// Does nothing.
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The log of one test, which runs on one thread.
pub(crate) struct Log(Text);

impl Log {
    /// Starts to keep what this thread logs, at every level.
    pub(crate) fn capture() -> Self {
        static ONCE: Once = Once::new();
        ONCE.call_once(|| {
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_ansi(false)
                .without_time()
                .with_writer(|| ToSink)
                .init();
        });
        let text = Text::default();
        SINK.set(Some(text.clone()));
        Self(text)
    }

    /// Returns everything so far.
    pub(crate) fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }

    /// Counts the lines that hold `part`.
    pub(crate) fn count(&self, part: &str) -> usize {
        self.text()
            .lines()
            .filter(|line| line.contains(part))
            .count()
    }
}
