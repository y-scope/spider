//! Executor log actor.
//!
//! Every spawned `spider-task-executor` subprocess has its own coroutine forwarding the
//! subprocess's log output, so writes to the stream are concurrent and may overlap across executor
//! respawns. A single actor task owns the stream and appends one line at a time, which is what
//! makes each forwarded line land whole.

use std::io;

use spider_utils::shutdown::ShutdownHandle;
#[cfg(test)]
use tokio::io::AsyncBufReadExt;
#[cfg(test)]
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
#[cfg(test)]
use tokio::io::BufReader;
use tokio::io::BufWriter;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// Cloneable handle for sending log lines into the running actor.
#[derive(Clone, Debug)]
pub struct ExecutorLogHandle {
    sender: mpsc::Sender<String>,
}

impl ExecutorLogHandle {
    /// Sends one log line to the actor in a fire-and-forget manner.
    ///
    /// `line` should not carry a trailing newline: the actor appends one.
    pub async fn write_line(&self, line: String) {
        let _ = self.sender.send(line).await;
    }
}

/// Spawns the executor log actor on the current tokio runtime.
///
/// The actor exits once every [`ExecutorLogHandle`] has been dropped and the lines they queued have
/// been written out, or earlier if the output stream fails. A write or flush failure requests fatal
/// shutdown. The actor drains queued lines even after shutdown is requested.
///
/// # Type Parameters
///
/// * `WriterType` - The output stream that the actor takes ownership of and appends log lines to.
///
/// # Returns
///
/// A tuple containing:
///
/// * A handle for sending log lines to the actor.
/// * The spawned actor's [`JoinHandle`].
pub fn spawn<WriterType: AsyncWrite + Unpin + Send + 'static>(
    writer: WriterType,
    shutdown_handle: ShutdownHandle,
) -> (ExecutorLogHandle, JoinHandle<()>) {
    let (sender, receiver) = mpsc::channel(LINE_CHANNEL_CAP);
    let actor = ExecutorLogActor {
        receiver,
        writer: BufWriter::new(writer),
        shutdown_handle,
    };
    let join = tokio::spawn(actor.run());
    (ExecutorLogHandle { sender }, join)
}

/// Spawns a task draining `reader` line by line until the writing end of the stream is dropped.
///
/// The drain has to run concurrently with the actor, otherwise a full stream buffer would deadlock
/// the caller.
///
/// # Type Parameters
///
/// * `ReaderType` - The stream the collector takes ownership of and reads lines from.
///
/// # Returns
///
/// The spawned task's [`JoinHandle`], resolving to every line read.
///
/// # Panics
///
/// The spawned task panics if reading from `reader` fails.
#[cfg(test)]
pub fn spawn_line_collector<ReaderType: AsyncRead + Unpin + Send + 'static>(
    reader: ReaderType,
) -> JoinHandle<Vec<String>> {
    tokio::spawn(async move {
        let mut lines = BufReader::new(reader).lines();
        let mut collected = Vec::new();
        while let Some(line) = lines.next_line().await.expect("failed to read a line") {
            collected.push(line);
        }
        collected
    })
}

/// Capacity of the log line channel between the producers and the actor.
///
/// The channel is deliberately bounded: once it fills, producers block instead of dropping lines,
/// and the resulting backpressure propagates into the executors' log pipes.
const LINE_CHANNEL_CAP: usize = 1024;

/// The actor's owned state. Lives entirely inside the spawned task.
///
/// # Type Parameters
///
/// * `WriterType` - The output stream that the actor appends log lines to.
struct ExecutorLogActor<WriterType: AsyncWrite + Unpin> {
    receiver: mpsc::Receiver<String>,
    writer: BufWriter<WriterType>,
    shutdown_handle: ShutdownHandle,
}

impl<WriterType: AsyncWrite + Unpin> ExecutorLogActor<WriterType> {
    /// Appends each log line as it arrives. Once all senders are dropped, the actor drains any
    /// remaining lines and flushes the output stream.
    ///
    /// An append error stops the actor from reading further lines and requests fatal shutdown
    /// before the final flush. A failed final flush also requests fatal shutdown.
    ///
    /// Requesting graceful shutdown on exit is safe because the process pool holds an
    /// [`ExecutorLogHandle`] until the runtime drops the pool during shutdown. A graceful request
    /// preserves any earlier fatal shutdown request.
    async fn run(mut self) {
        // Channel closure is the actor's only shutdown signal: `recv` yields `None` only once every
        // sender is gone and the queue is drained, so no queued line can be lost.
        while let Some(line) = self.receiver.recv().await {
            if let Err(e) = self.append_line(&line).await {
                tracing::error!(
                    err = % e,
                    "Failed to write an executor log line. Executor log actor shutting down."
                );
                self.shutdown_handle.shut_down_fatally();
                break;
            }
        }

        if let Err(e) = self.writer.flush().await {
            tracing::error!(err = % e, "Failed to flush the final executor log lines.");
            self.shutdown_handle.shut_down_fatally();
        }

        tracing::info!("Executor log actor exited. Cancelling the runtime.");
        self.shutdown_handle.shut_down_gracefully();
    }

    /// Appends one newline-terminated line to the output stream.
    ///
    /// # Errors
    ///
    /// ## Forwarded from calls
    ///
    /// * [`AsyncWriteExt::write_all`]'s errors.
    /// * [`AsyncWriteExt::flush`]'s errors.
    async fn append_line(&mut self, line: &str) -> io::Result<()> {
        self.writer.write_all(line.as_bytes()).await?;
        self.writer.write_all(b"\n").await?;

        // NOTE: Flushing only once the queue runs dry coalesces a burst into a single syscall while
        // still writing a lone line out immediately. The size-based flushing is implicitly enforced
        // by [`BufWriter`].
        if self.receiver.is_empty() {
            self.writer.flush().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::pin::Pin;
    use std::task::Context;
    use std::task::Poll;
    use std::time::Duration;

    use spider_utils::shutdown::ShutdownHandle;
    use tokio::io::AsyncWrite;
    use tokio::task::JoinHandle;

    use super::spawn;
    use super::spawn_line_collector;

    /// Buffer capacity of the in-memory stream standing in for the actor's output.
    ///
    /// Deliberately smaller than the payload of the tests that write many lines, so that the actor
    /// has to interleave with the reader instead of writing everything into the buffer at once.
    const DUPLEX_BUF_CAP: usize = 32;

    /// Output stream that fails a single write or flush independently.
    enum TestWriter {
        FailNextWrite,
        FailNextFlush,
        Healthy,
    }

    impl AsyncWrite for TestWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            if matches!(*self, Self::FailNextWrite) {
                // The final flush retries the buffered write. Let that retry succeed.
                *self = Self::Healthy;
                return Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)));
            }
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            if matches!(*self, Self::FailNextFlush) {
                *self = Self::Healthy;
                return Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)));
            }
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// Joins the actor with a short upper bound so a stuck task surfaces as a test failure instead
    /// of an infinite hang.
    async fn join_actor(join: JoinHandle<()>) {
        tokio::time::timeout(Duration::from_secs(1), join)
            .await
            .expect("actor did not exit within 1s")
            .expect("actor task panicked");
    }

    /// Joins the collector spawned by [`spawn_line_collector`] with a short upper bound.
    ///
    /// # Returns
    ///
    /// Every line the collector read.
    async fn join_collector(collector: JoinHandle<Vec<String>>) -> Vec<String> {
        tokio::time::timeout(Duration::from_secs(1), collector)
            .await
            .expect("collector did not exit within 1s")
            .expect("collector task panicked")
    }

    #[tokio::test]
    async fn lines_are_written_in_order() {
        const LINE_COUNT: usize = 64;

        let (writer, reader) = tokio::io::duplex(DUPLEX_BUF_CAP);
        let collector = spawn_line_collector(reader);
        let (handle, join) = spawn(writer, ShutdownHandle::new());

        let expected: Vec<String> = (0..LINE_COUNT)
            .map(|i| format!("executor line {i}"))
            .collect();
        for line in &expected {
            handle.write_line(line.clone()).await;
        }
        drop(handle);

        join_actor(join).await;
        assert_eq!(join_collector(collector).await, expected);
    }

    #[tokio::test]
    async fn queued_lines_are_written_before_exit() {
        let (writer, reader) = tokio::io::duplex(DUPLEX_BUF_CAP);
        let collector = spawn_line_collector(reader);
        let shutdown_handle = ShutdownHandle::new();
        let (handle, join) = spawn(writer, shutdown_handle.clone());

        let expected = vec!["first".to_owned(), "second".to_owned(), "third".to_owned()];
        for line in &expected {
            handle.write_line(line.clone()).await;
        }
        drop(handle);

        join_actor(join).await;
        assert_eq!(join_collector(collector).await, expected);
        assert!(shutdown_handle.is_cancelled());
        assert!(!shutdown_handle.is_fatal());
    }

    #[tokio::test]
    async fn cloned_handles_share_the_writer() {
        let (writer, reader) = tokio::io::duplex(DUPLEX_BUF_CAP);
        let collector = spawn_line_collector(reader);
        let (handle, join) = spawn(writer, ShutdownHandle::new());
        let cloned_handle = handle.clone();

        handle.write_line("from the original".to_owned()).await;
        cloned_handle.write_line("from the clone".to_owned()).await;
        drop(handle);
        drop(cloned_handle);

        join_actor(join).await;
        assert_eq!(
            join_collector(collector).await,
            vec!["from the original".to_owned(), "from the clone".to_owned()]
        );
    }

    #[tokio::test]
    async fn flush_failure_upgrades_graceful_shutdown_to_fatal() {
        let shutdown_handle = ShutdownHandle::new();
        let (handle, join) = spawn(TestWriter::FailNextFlush, shutdown_handle.clone());
        shutdown_handle.shut_down_gracefully();
        drop(handle);

        join_actor(join).await;
        assert!(shutdown_handle.is_fatal());
    }

    #[tokio::test]
    async fn write_error_requests_fatal_shutdown() {
        let shutdown_handle = ShutdownHandle::new();
        let (handle, join) = spawn(TestWriter::FailNextWrite, shutdown_handle.clone());

        handle.write_line("into the void".to_owned()).await;

        // `handle` is deliberately still alive: the actor must exit on the broken stream alone,
        // without the channel closing.
        join_actor(join).await;
        assert!(shutdown_handle.is_cancelled());
        assert!(shutdown_handle.is_fatal());
        drop(handle);
    }
}
