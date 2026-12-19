//! Queue admission policy for one client's pending writes.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Tracks queued frame and byte usage for one client.
///
/// Admission is expected to be called by one core task. Clones share counters
/// so the writer can release capacity after a completed write.
#[derive(Clone, Debug)]
pub(crate) struct QueueLimit {
    max_frames: usize,
    max_bytes: usize,
    frames: Arc<AtomicUsize>,
    bytes: Arc<AtomicUsize>,
}

impl QueueLimit {
    /// Creates a queue limit with independent counters.
    pub(crate) fn new(max_frames: usize, max_bytes: usize) -> Self {
        Self {
            max_frames,
            max_bytes,
            frames: Arc::new(AtomicUsize::new(0)),
            bytes: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Admits one frame if both limits allow it.
    ///
    /// An oversized frame is admitted when the queue is empty, ensuring that
    /// one frame can always make progress. Once admitted, it occupies the
    /// queue until `release` is called after its write finishes.
    pub(crate) fn try_admit(&self, bytes: usize) -> bool {
        let frames = self.frames.load(Ordering::Acquire);
        let queued_bytes = self.bytes.load(Ordering::Relaxed);
        if frames >= self.max_frames {
            return false;
        }
        if frames != 0
            && queued_bytes
                .checked_add(bytes)
                .is_none_or(|sum| sum > self.max_bytes)
        {
            return false;
        }

        // Only the core task admits frames; concurrent releases only decrease
        // these counters, so the checks above remain sound.
        self.frames.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
        true
    }

    /// Releases one frame after its write has finished.
    pub(crate) fn release(&self, bytes: usize) {
        // Publish the byte release before making an empty queue visible to
        // admission, which may then admit an oversized frame.
        let previous_bytes = self.bytes.fetch_sub(bytes, Ordering::Relaxed);
        debug_assert!(previous_bytes >= bytes, "released more bytes than admitted");

        let previous_frames = self.frames.fetch_sub(1, Ordering::Release);
        debug_assert!(previous_frames > 0, "released a frame from an empty queue");
    }
}

#[cfg(test)]
mod tests {
    use super::QueueLimit;

    #[test]
    fn frame_limit_alone() {
        let queue = QueueLimit::new(2, usize::MAX);
        assert!(queue.try_admit(1));
        assert!(queue.try_admit(1));
        assert!(!queue.try_admit(0));
        queue.release(1);
        assert!(queue.try_admit(1));
    }

    #[test]
    fn byte_limit_alone() {
        let queue = QueueLimit::new(usize::MAX, 10);
        assert!(queue.try_admit(6));
        assert!(!queue.try_admit(5));
        queue.release(6);
        assert!(queue.try_admit(10));
    }

    #[test]
    fn oversized_first_frame_blocks_until_released() {
        let queue = QueueLimit::new(4, 10);
        assert!(queue.try_admit(11));
        assert!(!queue.try_admit(0));
        assert!(!queue.try_admit(1));
        queue.release(11);
        assert!(queue.try_admit(10));
    }

    #[test]
    fn in_flight_bytes_remain_accounted() {
        let queue = QueueLimit::new(2, 10);
        assert!(queue.try_admit(8));
        // Admission remains full until the writer reports completion.
        assert!(!queue.try_admit(3));
        queue.release(8);
        assert!(queue.try_admit(3));
    }

    #[test]
    fn scripted_counter_model() {
        let queue = QueueLimit::new(3, 10);
        let mut model = Vec::<usize>::new();
        for (admit, size) in [(true, 4), (true, 6), (false, 1), (true, 0), (false, 0)] {
            let expected = model.len() < 3
                && (model.is_empty()
                    || model
                        .iter()
                        .sum::<usize>()
                        .checked_add(size)
                        .is_some_and(|n| n <= 10));
            assert_eq!(expected, admit);
            assert_eq!(queue.try_admit(size), admit);
            if admit {
                model.push(size);
            }
        }

        for size in [4, 6, 0] {
            assert_eq!(model.remove(0), size);
            queue.release(size);
        }
        assert!(queue.try_admit(10));
    }

    #[test]
    fn concurrent_admit_and_release_never_drifts() {
        use std::sync::atomic::Ordering;
        use std::sync::mpsc;

        let queue = QueueLimit::new(64, 1024);
        let writer = queue.clone();
        let (sender, receiver) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            for size in receiver {
                writer.release(size);
            }
        });

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        for i in 0..300_000 {
            let size = i % 32 + 1;
            while !queue.try_admit(size) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "queue stayed full: counters drifted"
                );
                std::thread::yield_now();
            }
            sender.send(size).unwrap();
        }
        drop(sender);
        thread.join().unwrap();
        assert_eq!(queue.frames.load(Ordering::Relaxed), 0);
        assert_eq!(queue.bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn writer_clone_releases_from_another_thread() {
        let core = QueueLimit::new(1, 8);
        let writer = core.clone();
        assert!(core.try_admit(8));
        let thread = std::thread::spawn(move || writer.release(8));
        thread.join().unwrap();
        assert!(core.try_admit(8));
    }
}
