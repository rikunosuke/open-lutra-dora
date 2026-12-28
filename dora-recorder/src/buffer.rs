//! Messages on their way to the disk, bounded by their size in memory.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, RecvTimeoutError},
};
use std::time::Duration;

/// Approximate memory of a queued message besides its payload.
const MESSAGE_OVERHEAD: usize = 1024;

#[derive(Debug, PartialEq)]
pub enum Offer {
    Accepted,
    Full,
    /// The receiver is gone.
    Closed,
}

pub struct Sender<T> {
    queue: mpsc::Sender<(usize, T)>,
    used: Arc<AtomicUsize>,
    limit: usize,
}

pub struct Receiver<T> {
    queue: mpsc::Receiver<(usize, T)>,
    used: Arc<AtomicUsize>,
}

pub fn bounded<T>(limit: usize) -> (Sender<T>, Receiver<T>) {
    let (sender, receiver) = mpsc::channel();
    let used = Arc::new(AtomicUsize::new(0));
    (
        Sender {
            queue: sender,
            used: used.clone(),
            limit,
        },
        Receiver {
            queue: receiver,
            used,
        },
    )
}

impl<T> Sender<T> {
    /// Never blocks, so a stalled disk cannot pile up messages in dora's own
    /// queues, which are bounded by count only. A message larger than the
    /// whole limit is accepted when nothing else is waiting.
    pub fn offer(&self, payload_size: usize, message: T) -> Offer {
        let size = payload_size + MESSAGE_OVERHEAD;
        let used = self.used.load(Ordering::Acquire);
        if used > 0 && used + size > self.limit {
            return Offer::Full;
        }
        self.used.fetch_add(size, Ordering::AcqRel);
        match self.queue.send((size, message)) {
            Ok(()) => Offer::Accepted,
            Err(_) => Offer::Closed,
        }
    }
}

impl<T> Receiver<T> {
    /// Waits for a message, passes it to `handle`, and then frees its space.
    pub fn handle_next<R>(
        &self,
        timeout: Duration,
        handle: impl FnOnce(T) -> R,
    ) -> Result<R, RecvTimeoutError> {
        let (size, message) = self.queue.recv_timeout(timeout)?;
        let result = handle(message);
        self.used.fetch_sub(size, Ordering::AcqRel);
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: usize = 100_000;

    #[test]
    fn a_stalled_receiver_limits_memory_but_leaves_room_for_small_messages() {
        let (sender, receiver) = bounded(LIMIT);
        assert_eq!(sender.offer(60_000, "image"), Offer::Accepted);
        assert_eq!(sender.offer(60_000, "image"), Offer::Full);
        assert_eq!(sender.offer(100, "joint"), Offer::Accepted);

        receiver.handle_next(Duration::ZERO, |_| ()).unwrap();

        assert_eq!(sender.offer(60_000, "image"), Offer::Accepted);
    }

    #[test]
    fn a_message_counts_until_it_has_been_handled() {
        let (sender, receiver) = bounded(LIMIT);
        sender.offer(90_000, ());
        let during = receiver.handle_next(Duration::ZERO, |()| sender.offer(90_000, ()));
        assert_eq!(during, Ok(Offer::Full));
        assert_eq!(sender.offer(90_000, ()), Offer::Accepted);
    }

    #[test]
    fn an_oversized_message_passes_when_nothing_is_waiting() {
        let (sender, _receiver) = bounded(LIMIT);
        assert_eq!(sender.offer(2 * LIMIT, ()), Offer::Accepted);
        assert_eq!(sender.offer(0, ()), Offer::Full);
    }

    #[test]
    fn a_lost_receiver_is_reported() {
        let (sender, receiver) = bounded(LIMIT);
        drop(receiver);
        assert_eq!(sender.offer(1, ()), Offer::Closed);
    }
}
