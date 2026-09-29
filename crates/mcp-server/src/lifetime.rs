use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::watch;

#[derive(Debug, Clone)]
pub struct ConnectionLifetime {
    input_closed_at: Arc<watch::Sender<Option<Instant>>>,
    cancelled: Arc<watch::Sender<bool>>,
}

impl Default for ConnectionLifetime {
    fn default() -> Self {
        let (input_closed_at, _input_closed_receiver) = watch::channel(None);
        let (cancelled, _receiver) = watch::channel(false);
        Self {
            input_closed_at: Arc::new(input_closed_at),
            cancelled: Arc::new(cancelled),
        }
    }
}

impl ConnectionLifetime {
    pub fn close_input(&self) {
        let closed_at = Instant::now();
        self.input_closed_at.send_if_modified(|current| {
            if current.is_some() {
                false
            } else {
                *current = Some(closed_at);
                true
            }
        });
    }

    pub fn cancel(&self) {
        self.close_input();
        self.cancelled.send_replace(true);
    }

    pub fn is_input_closed(&self) -> bool {
        self.input_closed_at.borrow().is_some()
    }

    pub fn is_cancelled(&self) -> bool {
        *self.cancelled.borrow()
    }

    async fn input_closed_at(&self) -> Instant {
        let mut receiver = self.input_closed_at.subscribe();
        loop {
            if let Some(closed_at) = *receiver.borrow_and_update() {
                return closed_at;
            }
            receiver
                .changed()
                .await
                .expect("connection lifetime sender is retained");
        }
    }

    pub async fn cancelled(&self) {
        wait_for_true(&self.cancelled).await;
    }

    pub async fn cancelled_after_input_closed(&self, drain_timeout: Duration) {
        tokio::select! {
            () = self.cancelled() => {}
            () = async {
                let closed_at = self.input_closed_at().await;
                let drain_deadline = closed_at
                    .checked_add(drain_timeout)
                    .expect("validated EOF drain timeout cannot overflow Instant");
                tokio::select! {
                    () = self.cancelled() => {}
                    () = tokio::time::sleep_until(drain_deadline.into()) => {}
                }
            } => {}
        }
    }
}

async fn wait_for_true(sender: &watch::Sender<bool>) {
    let mut receiver = sender.subscribe();
    while !*receiver.borrow_and_update() {
        receiver
            .changed()
            .await
            .expect("connection lifetime sender is retained");
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn cancellation_is_idempotent_and_visible_to_current_and_late_waiters() {
        let lifetime = ConnectionLifetime::default();
        let waiting = lifetime.clone();
        let task = tokio::spawn(async move { waiting.cancelled().await });
        lifetime.cancel();
        lifetime.cancel();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("current waiter did not observe connection cancellation")
            .unwrap();
        assert!(lifetime.is_cancelled());
        tokio::time::timeout(Duration::from_secs(1), lifetime.cancelled())
            .await
            .expect("late waiter did not observe connection cancellation");
    }

    #[tokio::test]
    async fn normal_input_close_uses_the_bounded_drain_window() {
        let lifetime = ConnectionLifetime::default();
        lifetime.close_input();
        let closed_at = lifetime.input_closed_at().await;
        assert!(lifetime.is_input_closed());
        assert!(!lifetime.is_cancelled());
        assert!(
            tokio::time::timeout(Duration::from_millis(1), lifetime.cancelled())
                .await
                .is_err()
        );

        tokio::time::sleep(Duration::from_millis(5)).await;
        lifetime.close_input();
        assert_eq!(lifetime.input_closed_at().await, closed_at);
        tokio::time::timeout(
            Duration::from_millis(20),
            lifetime.cancelled_after_input_closed(Duration::from_millis(1)),
        )
        .await
        .expect("input close drain deadline was not observed");
    }
}
