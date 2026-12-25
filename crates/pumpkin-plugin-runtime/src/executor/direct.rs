//! Lets a thread borrow the Store data while the driver is between polls, so a short synchronous
//! host operation does not need to be handed to the driver task and waited for.
//!
//! Only sound for Stores that run no Wasm: every access the driver makes to the data happens
//! inside one of its polls, and each poll holds the same gate a borrowing thread holds.

use std::{
    cell::RefCell,
    future::{Future, poll_fn},
    pin::Pin,
    ptr,
    sync::{
        Arc, Condvar, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicPtr, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

/// How long a borrowing thread defers to a driver that is waiting for the gate.
const DRIVER_PRIORITY_WAIT: Duration = Duration::from_millis(1);

thread_local! {
    /// Gates this thread holds, so it never waits for itself.
    static HELD_GATES: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
}

#[derive(Default)]
struct GateState {
    held: bool,
    /// Set while the driver waits for its turn.
    driver: Option<Waker>,
    waiting_threads: usize,
}

pub(super) struct DirectAccess<T> {
    gate: Mutex<GateState>,
    released: Condvar,
    /// The Store data while its driver runs, null otherwise. Read only while holding the gate.
    data: AtomicPtr<T>,
    /// The driver's runtime, entered around borrowed operations like on the driver itself.
    pub(super) runtime: tokio::runtime::Handle,
}

/// Ownership of the gate, released on drop.
struct Held<'a, T>(&'a DirectAccess<T>);

impl<T> Drop for Held<'_, T> {
    fn drop(&mut self) {
        let key = self.0.key();
        HELD_GATES.with_borrow_mut(|held| held.retain(|gate| *gate != key));
        let mut state = self.0.state();
        state.held = false;
        let driver = state.driver.clone();
        if state.waiting_threads > 0 {
            self.0.released.notify_all();
        }
        drop(state);
        if let Some(driver) = driver {
            driver.wake();
        }
    }
}

impl<T> DirectAccess<T> {
    pub(super) fn new(runtime: tokio::runtime::Handle) -> Self {
        Self {
            gate: Mutex::new(GateState::default()),
            released: Condvar::new(),
            data: AtomicPtr::new(ptr::null_mut()),
            runtime,
        }
    }

    fn key(&self) -> usize {
        ptr::from_ref(self).addr()
    }

    fn state(&self) -> MutexGuard<'_, GateState> {
        self.gate.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn held_by_this_thread(&self) -> bool {
        HELD_GATES.with_borrow(|held| held.contains(&self.key()))
    }

    fn mark_held(&self) -> Held<'_, T> {
        HELD_GATES.with_borrow_mut(|held| held.push(self.key()));
        Held(self)
    }

    fn acquire(&self) -> Held<'_, T> {
        let mut state = self.state();
        let mut defer_to_driver = true;
        while state.held || (defer_to_driver && state.driver.is_some()) {
            state.waiting_threads += 1;
            if state.held {
                state = self
                    .released
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            } else {
                // Bounded: this thread may be what keeps the driver from being scheduled.
                let (next, timeout) = self
                    .released
                    .wait_timeout(state, DRIVER_PRIORITY_WAIT)
                    .unwrap_or_else(PoisonError::into_inner);
                state = next;
                defer_to_driver = !timeout.timed_out();
            }
            state.waiting_threads -= 1;
        }
        state.held = true;
        drop(state);
        self.mark_held()
    }

    /// Never blocks a runtime worker: a busy gate wakes the driver when it is released.
    fn poll_acquire(&self, cx: &Context<'_>) -> Poll<Held<'_, T>> {
        let mut state = self.state();
        if state.held {
            state.driver = Some(cx.waker().clone());
            return Poll::Pending;
        }
        state.held = true;
        state.driver = None;
        drop(state);
        Poll::Ready(self.mark_held())
    }

    pub(super) fn publish(&self, data: &mut T) {
        self.data.store(ptr::from_mut(data), Ordering::Release);
    }

    /// Ends borrowing. Must run, holding the gate, before the Store is dropped.
    pub(super) fn retract(&self) {
        self.data.store(ptr::null_mut(), Ordering::Release);
    }

    /// Runs `call` on this thread with the Store data, or hands `call` back if the data cannot
    /// be borrowed: the driver is not running, or this thread already holds the gate.
    pub(super) fn with<R, F: FnOnce(&mut T) -> R>(&self, call: F) -> Result<R, F> {
        if self.held_by_this_thread() {
            return Err(call);
        }
        let _held = self.acquire();
        let data = self.data.load(Ordering::Acquire);
        // SAFETY: a non-null pointer is the data of a live Store, because it is retracted under
        // the gate before the Store is dropped. Holding the gate excludes the driver's polls,
        // the only other accesses, and every other borrower.
        match unsafe { data.as_mut() } {
            Some(data) => Ok(call(data)),
            None => Err(call),
        }
    }
}

/// The driver future, polled only while holding the gate.
struct GatedDriver<T, F> {
    access: Arc<DirectAccess<T>>,
    /// `None` once dropped, which happens with the gate held.
    driver: Option<Pin<Box<F>>>,
}

impl<T, F> Drop for GatedDriver<T, F> {
    fn drop(&mut self) {
        // A runtime shutting down drops the driver, and its Store, outside any poll.
        let _held = (!self.access.held_by_this_thread()).then(|| self.access.acquire());
        self.access.retract();
        self.driver = None;
    }
}

pub(super) async fn gated<T, F: Future<Output = ()>>(access: Arc<DirectAccess<T>>, driver: F) {
    let mut gated = GatedDriver {
        access,
        driver: Some(Box::pin(driver)),
    };
    poll_fn(|cx| {
        let Poll::Ready(_held) = gated.access.poll_acquire(cx) else {
            return Poll::Pending;
        };
        gated
            .driver
            .as_mut()
            .map_or(Poll::Ready(()), |driver| driver.as_mut().poll(cx))
    })
    .await;
}
