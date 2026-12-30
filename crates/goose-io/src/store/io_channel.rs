// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Bounded async-producer -> sync-consumer (and sync-producer -> async-consumer) channels
//! decoupling the resident `goose-io` async Tokio runtime from synchronous CPU executor threads.
//!
//! Dropping the last [`IoReceiver`] atomically closes the channel, drains buffered items so any
//! attached memory reservations are freed immediately, wakes parked async producers, and aborts
//! every registered producer task on `goose-io`.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use parking_lot::Condvar;
use parking_lot::Mutex;
use tokio::task::AbortHandle;

#[derive(Default)]
pub(crate) struct AsyncIoSignal {
    generation: AtomicU64,
    wakers: Mutex<Vec<Arc<dyn goose_vector::IoSignalWaker>>>,
}

impl AsyncIoSignal {
    pub(crate) fn notify(&self) {
        let drained = {
            let mut wakers = self.wakers.lock();
            self.generation.fetch_add(1, Ordering::Release);
            std::mem::take(&mut *wakers)
        };
        for waker in drained {
            waker.wake();
        }
    }
}

impl goose_vector::IoWakeSignal for AsyncIoSignal {
    fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn subscribe(&self, waker: Arc<dyn goose_vector::IoSignalWaker>, observed: u64) -> bool {
        let mut wakers = self.wakers.lock();
        if self.generation() != observed {
            return false;
        }
        if !wakers.iter().any(|existing| Arc::ptr_eq(existing, &waker)) {
            wakers.push(waker);
        }
        true
    }
}

pub enum PollAsyncSlot<T> {
    Ready(T),
    Pending {
        signal: Arc<dyn goose_vector::IoWakeSignal>,
        observed: u64,
    },
}

pub(crate) struct CatchUnwindFuture<F>(pub(crate) Pin<Box<F>>);

impl<F: Future> Future for CatchUnwindFuture<F> {
    type Output = std::thread::Result<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.0.as_mut().poll(cx))) {
            Ok(Poll::Ready(out)) => Poll::Ready(Ok(out)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

pub(crate) struct AsyncIoFutureSlot<T> {
    result: Arc<Mutex<Option<std::thread::Result<T>>>>,
    signal: Arc<AsyncIoSignal>,
    abort: AbortHandle,
}

impl<T: Send + 'static> AsyncIoFutureSlot<T> {
    pub(crate) fn spawn(fut: impl Future<Output = T> + Send + 'static) -> Self {
        let result = Arc::new(Mutex::new(None));
        let signal = Arc::new(AsyncIoSignal::default());
        let res_bg = Arc::clone(&result);
        let sig_bg = Arc::clone(&signal);
        let handle = crate::object_store::spawn_io(async move {
            let out = CatchUnwindFuture(Box::pin(fut)).await;
            *res_bg.lock() = Some(out);
            sig_bg.notify();
        });
        Self {
            result,
            signal,
            abort: handle.abort_handle(),
        }
    }

    pub fn poll(&self) -> PollAsyncSlot<T> {
        let observed = goose_vector::IoWakeSignal::generation(self.signal.as_ref());
        if let Some(outcome) = self.result.lock().take() {
            match outcome {
                Ok(val) => PollAsyncSlot::Ready(val),
                Err(payload) => std::panic::resume_unwind(payload),
            }
        } else {
            PollAsyncSlot::Pending {
                signal: Arc::clone(&self.signal) as Arc<dyn goose_vector::IoWakeSignal>,
                observed,
            }
        }
    }
}

impl<T> Drop for AsyncIoFutureSlot<T> {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IoChannelClosed;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoTryRecvError {
    Empty,
    Disconnected,
}

struct OneshotState<T> {
    value: Option<T>,
    closed: bool,
}

pub struct IoOneshotSender<T> {
    shared: Arc<(Mutex<OneshotState<T>>, Condvar)>,
    sent: bool,
}

impl<T> IoOneshotSender<T> {
    pub fn send(mut self, value: T) {
        self.sent = true;
        let mut state = self.shared.0.lock();
        if !state.closed {
            state.value = Some(value);
            state.closed = true;
            drop(state);
            self.shared.1.notify_one();
        }
    }
}

impl<T> Drop for IoOneshotSender<T> {
    fn drop(&mut self) {
        if !self.sent {
            let mut state = self.shared.0.lock();
            state.closed = true;
            drop(state);
            self.shared.1.notify_one();
        }
    }
}

pub struct IoOneshotReceiver<T> {
    shared: Arc<(Mutex<OneshotState<T>>, Condvar)>,
}

impl<T> IoOneshotReceiver<T> {
    pub fn recv_blocking(self) -> Option<T> {
        let mut state = self.shared.0.lock();
        loop {
            if let Some(value) = state.value.take() {
                return Some(value);
            }
            if state.closed {
                return None;
            }
            self.shared.1.wait(&mut state);
        }
    }
}

impl<T> Drop for IoOneshotReceiver<T> {
    fn drop(&mut self) {
        self.shared.0.lock().closed = true;
    }
}

pub fn io_oneshot<T>() -> (IoOneshotSender<T>, IoOneshotReceiver<T>) {
    let shared = Arc::new((
        Mutex::new(OneshotState {
            value: None,
            closed: false,
        }),
        Condvar::new(),
    ));
    (
        IoOneshotSender {
            shared: Arc::clone(&shared),
            sent: false,
        },
        IoOneshotReceiver { shared },
    )
}

pub struct ProducerWaiter {
    id: u64,
    waker: Waker,
}

pub struct State<T> {
    items: VecDeque<T>,
    capacity: usize,
    senders: usize,
    receivers: usize,
    closed: bool,
    next_waiter_id: u64,
    pub producer_waiters: VecDeque<ProducerWaiter>,
    aborts: Vec<AbortHandle>,
}

pub struct Shared<T> {
    pub state: Mutex<State<T>>,
    ready: Condvar,
}

impl<T> Shared<T> {
    fn abort_all(aborts: Vec<AbortHandle>, waiters: VecDeque<ProducerWaiter>) {
        for abort in aborts {
            abort.abort();
        }
        for waiter in waiters {
            waiter.waker.wake();
        }
    }

    fn close_and_abort(&self, clear_items: bool) {
        let (dropped_items, aborts, waiters) = {
            let mut state = self.state.lock();
            state.closed = true;
            let items = if clear_items {
                std::mem::take(&mut state.items)
            } else {
                VecDeque::new()
            };
            let aborts = std::mem::take(&mut state.aborts);
            let waiters = std::mem::take(&mut state.producer_waiters);
            (items, aborts, waiters)
        };
        drop(dropped_items);
        Self::abort_all(aborts, waiters);
        self.ready.notify_all();
    }
}

pub struct IoSender<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for IoSender<T> {
    fn clone(&self) -> Self {
        self.shared.state.lock().senders += 1;
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T> Drop for IoSender<T> {
    fn drop(&mut self) {
        let last = {
            let mut state = self.shared.state.lock();
            state.senders = state.senders.saturating_sub(1);
            state.senders == 0
        };
        if last {
            self.shared.ready.notify_all();
        }
    }
}

impl<T> IoSender<T> {
    pub(crate) fn is_closed(&self) -> bool {
        let state = self.shared.state.lock();
        state.closed || state.receivers == 0
    }

    pub fn send(&self, item: T) -> IoSendFuture<'_, T> {
        IoSendFuture {
            shared: &self.shared,
            item: Some(item),
            waiter_id: None,
        }
    }
}

pub struct IoSendFuture<'a, T> {
    shared: &'a Shared<T>,
    item: Option<T>,
    waiter_id: Option<u64>,
}

impl<T> Unpin for IoSendFuture<'_, T> {}

impl<T> Future for IoSendFuture<'_, T> {
    type Output = Result<(), IoChannelClosed>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let mut state = this.shared.state.lock();
        if state.closed || state.receivers == 0 {
            if let Some(id) = this.waiter_id.take() {
                state.producer_waiters.retain(|w| w.id != id);
            }
            this.item = None;
            return Poll::Ready(Err(IoChannelClosed));
        }
        if state.items.len() < state.capacity {
            if let Some(id) = this.waiter_id.take() {
                state.producer_waiters.retain(|w| w.id != id);
            }
            let item = this
                .item
                .take()
                .expect("IoSendFuture polled after completion");
            state.items.push_back(item);
            drop(state);
            this.shared.ready.notify_one();
            return Poll::Ready(Ok(()));
        }
        if let Some(id) = this.waiter_id
            && let Some(existing) = state.producer_waiters.iter_mut().find(|w| w.id == id)
        {
            if !existing.waker.will_wake(cx.waker()) {
                existing.waker.clone_from(cx.waker());
            }
            return Poll::Pending;
        }
        let id = state.next_waiter_id;
        state.next_waiter_id = state.next_waiter_id.wrapping_add(1);
        state.producer_waiters.push_back(ProducerWaiter {
            id,
            waker: cx.waker().clone(),
        });
        this.waiter_id = Some(id);
        Poll::Pending
    }
}

impl<T> Drop for IoSendFuture<'_, T> {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            let next_waker = {
                let mut state = self.shared.state.lock();
                state.producer_waiters.retain(|w| w.id != id);
                if !state.closed && state.items.len() < state.capacity {
                    state.producer_waiters.pop_front().map(|w| w.waker)
                } else {
                    None
                }
            };
            if let Some(waker) = next_waker {
                waker.wake();
            }
        }
    }
}

pub struct IoReceiver<T> {
    pub shared: Arc<Shared<T>>,
}

impl<T> Clone for IoReceiver<T> {
    fn clone(&self) -> Self {
        self.shared.state.lock().receivers += 1;
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T> Drop for IoReceiver<T> {
    fn drop(&mut self) {
        let last = {
            let mut state = self.shared.state.lock();
            state.receivers = state.receivers.saturating_sub(1);
            state.receivers == 0
        };
        if last {
            self.shared.close_and_abort(true);
        }
    }
}

impl<T> IoReceiver<T> {
    pub fn attach_abort(&self, abort: AbortHandle) {
        let abort_now = {
            let mut state = self.shared.state.lock();
            if state.closed || state.receivers == 0 {
                Some(abort)
            } else {
                state.aborts.push(abort);
                None
            }
        };
        if let Some(abort) = abort_now {
            abort.abort();
        }
    }

    pub(crate) fn close_and_abort(&self) {
        self.shared.close_and_abort(true);
    }

    fn pop_locked(state: &mut State<T>) -> Option<(T, Option<Waker>)> {
        let item = state.items.pop_front()?;
        let wake = (!state.closed && state.items.len() < state.capacity)
            .then(|| state.producer_waiters.pop_front().map(|w| w.waker))
            .flatten();
        Some((item, wake))
    }

    pub(crate) fn is_disconnected(&self) -> bool {
        let state = self.shared.state.lock();
        state.items.is_empty() && (state.closed || state.senders == 0)
    }

    pub fn try_recv(&self) -> Result<T, IoTryRecvError> {
        let mut state = self.shared.state.lock();
        if let Some((item, wake)) = Self::pop_locked(&mut state) {
            drop(state);
            if let Some(waker) = wake {
                waker.wake();
            }
            return Ok(item);
        }
        if state.closed || state.senders == 0 {
            Err(IoTryRecvError::Disconnected)
        } else {
            Err(IoTryRecvError::Empty)
        }
    }

    pub fn recv_blocking(&self) -> Option<T> {
        let mut state = self.shared.state.lock();
        loop {
            if let Some((item, wake)) = Self::pop_locked(&mut state) {
                drop(state);
                if let Some(waker) = wake {
                    waker.wake();
                }
                return Some(item);
            }
            if state.closed || state.senders == 0 {
                return None;
            }
            self.shared.ready.wait(&mut state);
        }
    }
}

pub fn bounded_io_channel<T>(capacity: usize) -> (IoSender<T>, IoReceiver<T>) {
    let shared = Arc::new(Shared {
        state: Mutex::new(State {
            items: VecDeque::with_capacity(capacity.clamp(1, 256)),
            capacity: capacity.max(1),
            senders: 1,
            receivers: 1,
            closed: false,
            next_waiter_id: 0,
            producer_waiters: VecDeque::new(),
            aborts: Vec::new(),
        }),
        ready: Condvar::new(),
    });
    (
        IoSender {
            shared: Arc::clone(&shared),
        },
        IoReceiver { shared },
    )
}
