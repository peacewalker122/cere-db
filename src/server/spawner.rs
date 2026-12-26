use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

pub trait TaskSpawner: Send + Sync + 'static {
    fn spawn(&self, task: BoxFuture<()>);

    fn spawn_blocking(&self, job: Box<dyn FnOnce() + Send + 'static>) {
        self.spawn(Box::pin(async move {
            job();
        }));
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct TokioSpawner;

impl TaskSpawner for TokioSpawner {
    fn spawn(&self, task: BoxFuture<()>) {
        tokio::spawn(task);
    }

    fn spawn_blocking(&self, job: Box<dyn FnOnce() + Send + 'static>) {
        tokio::task::spawn_blocking(job);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepOutcome {
    Empty,
    Pending,
    Ready,
}

#[derive(Default)]
pub struct DeterministicSpawner {
    tasks: Mutex<VecDeque<BoxFuture<()>>>,
    spawned: AtomicUsize,
    completed: AtomicUsize,
}

impl DeterministicSpawner {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn pending_count(&self) -> usize {
        self.tasks
            .lock()
            .map(|queue| queue.len())
            .unwrap_or(0)
    }

    pub fn spawned_count(&self) -> usize {
        self.spawned.load(Ordering::SeqCst)
    }

    pub fn completed_count(&self) -> usize {
        self.completed.load(Ordering::SeqCst)
    }

    pub fn step_one(&self, index: usize) -> StepOutcome {
        let task = {
            let Ok(mut queue) = self.tasks.lock() else {
                return StepOutcome::Empty;
            };
            if queue.is_empty() {
                return StepOutcome::Empty;
            }
            let target = index % queue.len();
            queue.remove(target)
        };
        let Some(mut task) = task else {
            return StepOutcome::Empty;
        };
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match task.as_mut().poll(&mut cx) {
            Poll::Ready(()) => {
                self.completed.fetch_add(1, Ordering::SeqCst);
                StepOutcome::Ready
            }
            Poll::Pending => {
                if let Ok(mut queue) = self.tasks.lock() {
                    queue.push_back(task);
                }
                StepOutcome::Pending
            }
        }
    }

    pub fn run_schedule(&self, schedule: &[usize]) -> usize {
        let mut steps = 0usize;
        for &idx in schedule {
            if self.pending_count() == 0 {
                break;
            }
            self.step_one(idx);
            steps += 1;
        }
        steps
    }

    pub fn run_round_robin(&self, max_steps: usize) -> usize {
        let mut steps = 0usize;
        while steps < max_steps && self.pending_count() > 0 {
            self.step_one(0);
            steps += 1;
        }
        steps
    }
}

impl TaskSpawner for DeterministicSpawner {
    fn spawn(&self, task: BoxFuture<()>) {
        if let Ok(mut queue) = self.tasks.lock() {
            queue.push_back(task);
            self.spawned.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_schedule_controls_execution_order() {
        let spawner = DeterministicSpawner::new();
        let log = Arc::new(Mutex::new(Vec::new()));
        for id in [1u8, 2, 3] {
            let log_ref = Arc::clone(&log);
            spawner.spawn(Box::pin(async move {
                log_ref.lock().unwrap().push(id);
            }));
        }
        assert_eq!(spawner.spawned_count(), 3);
        assert_eq!(spawner.pending_count(), 3);
        assert_eq!(spawner.run_schedule(&[2, 0, 0]), 3);
        assert_eq!(spawner.completed_count(), 3);
        assert_eq!(spawner.pending_count(), 0);
        assert_eq!(*log.lock().unwrap(), vec![3, 1, 2]);
    }

    #[test]
    fn nested_spawn_and_spawn_blocking_do_not_deadlock() {
        let spawner = DeterministicSpawner::new();
        let log = Arc::new(Mutex::new(Vec::new()));
        let outer_spawner = Arc::clone(&spawner);
        let outer_log = Arc::clone(&log);
        spawner.spawn(Box::pin(async move {
            outer_log.lock().unwrap().push("outer");
            let inner_log = Arc::clone(&outer_log);
            outer_spawner.spawn_blocking(Box::new(move || {
                inner_log.lock().unwrap().push("blocking");
            }));
        }));
        let steps = spawner.run_round_robin(10);
        assert_eq!(steps, 2);
        assert_eq!(spawner.spawned_count(), 2);
        assert_eq!(spawner.completed_count(), 2);
        assert_eq!(*log.lock().unwrap(), vec!["outer", "blocking"]);
    }
}
