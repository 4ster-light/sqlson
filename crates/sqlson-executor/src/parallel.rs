//! Shared worker pool and ordered result collection for parallel operators.
//!
//! # Execution contract
//!
//! Parallel operators split their work into independent *tasks* and submit
//! them to one lazily started pool of owned threads per [`Runtime`]. The
//! pool preserves the engine's serial semantics:
//!
//! - Tasks are numbered in logical order and their results are released in
//!   that order, so the output is exactly the concatenation of the serial
//!   outputs.
//! - The first error in logical order wins. Batches a task produced before
//!   failing are emitted first, then the error; every later result is
//!   discarded and outstanding work is cancelled.
//! - Dropping a result stream cancels its outstanding tasks, so a satisfied
//!   `LIMIT` never surfaces errors from rows it skipped.
//! - At most `workers × 2` tasks are in flight, which bounds the memory held
//!   by prefetched work.
//! - Tasks are leaf computations. A worker never waits for another task and
//!   never submits nested work: subqueries evaluated inside a task detect the
//!   worker scope and run serially, so nested parallelism cannot exhaust the
//!   pool.
//! - Tasks run on the calling thread until a per-operator threshold is
//!   reached, so small queries pay no thread-dispatch cost and never start
//!   the pool.
//!
//! Batch boundaries are not part of the contract: a parallel stream may
//! yield the same rows in a different number of batches than a serial one.

use std::any::Any;
use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use sqlson_types::{Batch, Error, Result};

use crate::budget::ExecutionBudget;
use crate::runtime::Runtime;

thread_local! {
    static IN_WORKER: Cell<bool> = const { Cell::new(false) };
}

/// True while executing inside a worker thread of a [`WorkerPool`].
///
/// Operators consult this to keep nested query execution serial; see
/// [`Runtime::parallel_enabled`].
pub(crate) fn in_worker() -> bool {
    IN_WORKER.with(|flag| flag.get())
}

/// Outstanding tasks allowed per worker; bounds prefetched work.
const IN_FLIGHT_PER_WORKER: usize = 2;

/// How long a collector waits for a result before checking that the pool is
/// still able to produce it.
const LIVENESS_INTERVAL: Duration = Duration::from_secs(1);

/// The result of one task: the values it produced before stopping and the
/// error that stopped it, if any.
#[derive(Debug)]
pub(crate) struct TaskOutput<T> {
    /// Values produced in task order before `error` or the end of the task.
    pub(crate) value: T,
    /// Error that ended the task early.
    pub(crate) error: Option<Error>,
}

impl<T> TaskOutput<T> {
    /// A task that completed without an error.
    pub(crate) fn ok(value: T) -> Self {
        Self { value, error: None }
    }

    /// A task that stopped at `error` after producing `value`.
    pub(crate) fn failed(value: T, error: Error) -> Self {
        Self {
            value,
            error: Some(error),
        }
    }

    /// Runs `task`, converting a panic inside it into an error so a worker
    /// panic surfaces as a query error instead of poisoning the pool.
    pub(crate) fn catching_panics(task: impl FnOnce() -> Self) -> Self
    where
        T: Default,
    {
        match catch_unwind(AssertUnwindSafe(task)) {
            Ok(output) => output,
            Err(payload) => Self::failed(T::default(), panic_error(payload)),
        }
    }
}

/// Converts a panic payload into an engine error.
fn panic_error(payload: Box<dyn Any + Send>) -> Error {
    let message = payload
        .downcast_ref::<&str>()
        .map(|message| (*message).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_string());
    Error::Internal(format!("query worker panicked: {message}"))
}

/// One unit of leaf work that produces a `TaskOutput<T>`.
pub(crate) type Task<T> = Box<dyn FnOnce() -> TaskOutput<T> + Send>;

/// Produces the next task in logical order, or `None` after the last one.
///
/// A source is only ever pulled from the thread that consumes the results.
pub(crate) type TaskSource<T> = Box<dyn FnMut() -> Option<Task<T>> + Send>;

/// What a worker stored for one task ordinal.
enum Slot {
    /// The task ran and returned this output.
    Output(Box<dyn Any + Send>),
    /// The task was skipped because its collector cancelled it.
    Skipped,
    /// The worker that took the task exited without completing it.
    Lost,
}

/// Per-collector state shared with the workers running its tasks.
struct Shared {
    state: Mutex<SharedState>,
    ready: Condvar,
}

#[derive(Default)]
struct SharedState {
    results: BTreeMap<u64, Slot>,
    cancelled: bool,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, SharedState> {
        // A panic in engine code must never make a collector hang; the state
        // itself is a plain map and flag that stay consistent.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn complete(&self, ordinal: u64, slot: Slot) {
        self.lock().results.insert(ordinal, slot);
        self.ready.notify_all();
    }

    fn is_cancelled(&self) -> bool {
        self.lock().cancelled
    }

    fn cancel(&self) {
        self.lock().cancelled = true;
        self.ready.notify_all();
    }

    /// Waits for the result of `ordinal`.
    ///
    /// `pool_alive` is checked whenever the wait times out: if no worker is
    /// left to produce the result, waiting would never finish, so the
    /// collector fails instead of hanging. The execution `budget` is also
    /// checked before and after each wait so timeouts cancel promptly.
    fn take<T>(
        &self,
        ordinal: u64,
        budget: &ExecutionBudget,
        pool_alive: impl Fn() -> bool,
    ) -> Result<TaskOutput<T>>
    where
        T: Send + 'static,
    {
        budget.check()?;
        let mut state = self.lock();
        loop {
            if let Some(slot) = state.results.remove(&ordinal) {
                return match slot {
                    Slot::Output(output) => output
                        .downcast::<TaskOutput<T>>()
                        .map(|boxed| *boxed)
                        .map_err(|_| {
                            Error::Internal(
                                "parallel task returned an unexpected result type".to_string(),
                            )
                        }),
                    Slot::Skipped => Err(Error::Internal(
                        "parallel task was cancelled before it ran".to_string(),
                    )),
                    Slot::Lost => Err(Error::Internal(
                        "query worker exited before completing its task".to_string(),
                    )),
                };
            }
            budget.check()?;
            let wait = budget
                .remaining_timeout()
                .map_or(LIVENESS_INTERVAL, |remaining| {
                    remaining.min(LIVENESS_INTERVAL)
                });
            if wait.is_zero() {
                drop(state);
                budget.check()?;
                return Err(Error::resource_limit("query exceeded timeout"));
            }
            state = match self.ready.wait_timeout(state, wait) {
                Ok((guard, _)) => guard,
                Err(poisoned) => poisoned.into_inner().0,
            };
            budget.check()?;
            if !pool_alive() {
                return Err(Error::Internal(
                    "query worker pool stopped before a task completed".to_string(),
                ));
            }
        }
    }
}

/// A type-erased task as seen by the pool.
struct ErasedJob {
    ordinal: u64,
    shared: Arc<Shared>,
    budget: Arc<ExecutionBudget>,
    run: Box<dyn FnOnce() -> Box<dyn Any + Send> + Send>,
}

/// Work queue shared by the workers of one pool.
struct JobQueue {
    state: Mutex<QueueState>,
    signal: Condvar,
}

struct QueueState {
    jobs: VecDeque<ErasedJob>,
    closed: bool,
}

impl JobQueue {
    fn push(&self, job: ErasedJob) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            return;
        }
        state.jobs.push_back(job);
        drop(state);
        self.signal.notify_one();
    }

    fn pop(&self) -> Option<ErasedJob> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(job) = state.jobs.pop_front() {
                return Some(job);
            }
            if state.closed {
                return None;
            }
            state = self
                .signal
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.closed = true;
        state.jobs.clear();
        drop(state);
        self.signal.notify_all();
    }
}

/// A pool of owned worker threads shared by every parallel stream of one
/// [`Runtime`].
///
/// The pool starts on the first dispatched task and shuts down, joining its
/// threads, when the last stream that could use it is dropped.
pub(crate) struct WorkerPool {
    inner: Arc<PoolInner>,
}

struct PoolInner {
    queue: Arc<JobQueue>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    active: Arc<AtomicUsize>,
}

impl WorkerPool {
    /// Starts `worker_count` worker threads (at least one).
    pub(crate) fn start(worker_count: usize) -> Result<Self> {
        let worker_count = worker_count.max(1);
        let queue = Arc::new(JobQueue {
            state: Mutex::new(QueueState {
                jobs: VecDeque::new(),
                closed: false,
            }),
            signal: Condvar::new(),
        });
        let active = Arc::new(AtomicUsize::new(0));
        let mut workers: Vec<JoinHandle<()>> = Vec::with_capacity(worker_count);
        for index in 0..worker_count {
            // Count the worker before spawning it so `is_alive` is already
            // true when `start` returns; a failed spawn undoes the count.
            active.fetch_add(1, AtomicOrdering::SeqCst);
            let worker_active = Arc::clone(&active);
            let worker_queue = Arc::clone(&queue);
            let spawned = std::thread::Builder::new()
                .name(format!("sqlson-worker-{index}"))
                .spawn(move || worker_loop(&worker_queue, worker_active));
            match spawned {
                Ok(handle) => workers.push(handle),
                Err(error) => {
                    active.fetch_sub(1, AtomicOrdering::SeqCst);
                    // Let the threads that did start finish, then report.
                    queue.close();
                    for handle in workers.drain(..) {
                        let _ = handle.join();
                    }
                    return Err(Error::Internal(format!(
                        "failed to start query worker threads: {error}"
                    )));
                }
            }
        }
        Ok(Self {
            inner: Arc::new(PoolInner {
                queue,
                workers: Mutex::new(workers),
                active,
            }),
        })
    }

    /// True while at least one worker thread is running.
    pub(crate) fn is_alive(&self) -> bool {
        self.inner.active.load(AtomicOrdering::SeqCst) > 0
    }

    fn submit(&self, job: ErasedJob) -> Result<()> {
        let closed = self
            .inner
            .queue
            .state
            .lock()
            .map_or(true, |state| state.closed);
        if closed {
            return Err(Error::Internal(
                "query worker pool is shut down".to_string(),
            ));
        }
        self.inner.queue.push(job);
        Ok(())
    }
}

impl Drop for PoolInner {
    fn drop(&mut self) {
        self.queue.close();
        let workers: Vec<JoinHandle<()>> = std::mem::take(
            self.workers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_mut(),
        );
        // Worker bodies cannot panic: task panics are caught per task and the
        // queue and result locks recover from poisoning. Joining is therefore
        // only a synchronization step.
        for handle in workers {
            let _ = handle.join();
        }
    }
}

/// Marks the task a worker is currently running.
///
/// If the worker exits while the mark is still set, the task's slot is
/// recorded as [`Slot::Lost`] so its collector fails instead of waiting.
struct InProgress {
    shared: Option<Arc<Shared>>,
    ordinal: u64,
}

impl Drop for InProgress {
    fn drop(&mut self) {
        if let Some(shared) = &self.shared {
            shared.complete(self.ordinal, Slot::Lost);
        }
    }
}

/// Counts a running worker; decrements when the thread exits.
struct ActiveWorker(Arc<AtomicUsize>);

impl Drop for ActiveWorker {
    fn drop(&mut self) {
        self.0.fetch_sub(1, AtomicOrdering::SeqCst);
    }
}

/// Resets the worker-scope flag when a task finishes, even while unwinding.
struct WorkerScope;

impl Drop for WorkerScope {
    fn drop(&mut self) {
        IN_WORKER.with(|flag| flag.set(false));
    }
}

fn worker_loop(queue: &JobQueue, active: Arc<AtomicUsize>) {
    let _active = ActiveWorker(active);
    while let Some(job) = queue.pop() {
        let mut progress = InProgress {
            shared: Some(Arc::clone(&job.shared)),
            ordinal: job.ordinal,
        };
        let slot = if job.shared.is_cancelled() || job.budget.is_cancelled() {
            Slot::Skipped
        } else {
            IN_WORKER.with(|flag| flag.set(true));
            let _scope = WorkerScope;
            Slot::Output((job.run)())
        };
        progress.shared = None;
        job.shared.complete(job.ordinal, slot);
    }
}

/// Runs tasks in logical order and releases their results in that order.
///
/// See the [module documentation](self) for the guarantees.
pub(crate) struct OrderedTasks<T> {
    runtime: Arc<Runtime>,
    shared: Arc<Shared>,
    source: TaskSource<T>,
    exhausted: bool,
    finished: bool,
    next_emit: u64,
    dispatched: u64,
    inline_remaining: usize,
    max_in_flight: u64,
}

impl<T> OrderedTasks<T>
where
    T: Default + Send + 'static,
{
    /// Creates a collector over `source`.
    ///
    /// The first `inline_tasks` tasks run on the calling thread; after that
    /// tasks are dispatched to the shared worker pool.
    pub(crate) fn new(runtime: Arc<Runtime>, inline_tasks: usize, source: TaskSource<T>) -> Self {
        let max_in_flight = (runtime.workers() * IN_FLIGHT_PER_WORKER).max(2);
        Self {
            runtime,
            shared: Arc::new(Shared {
                state: Mutex::new(SharedState::default()),
                ready: Condvar::new(),
            }),
            source,
            exhausted: false,
            finished: false,
            next_emit: 0,
            dispatched: 0,
            inline_remaining: inline_tasks,
            max_in_flight: u64::try_from(max_in_flight).unwrap_or(u64::MAX),
        }
    }

    /// Dispatches tasks until the in-flight window is full or the source is
    /// exhausted.
    fn fill(&mut self) {
        while !self.exhausted && self.dispatched - self.next_emit < self.max_in_flight {
            if let Err(error) = self.runtime.budget().check() {
                let ordinal = self.dispatched;
                self.dispatched += 1;
                self.exhausted = true;
                self.shared.complete(
                    ordinal,
                    Slot::Output(Box::new(TaskOutput::<T>::failed(T::default(), error))),
                );
                break;
            }
            let Some(task) = (self.source)() else {
                self.exhausted = true;
                break;
            };
            let ordinal = self.dispatched;
            self.dispatched += 1;
            if self.inline_remaining > 0 {
                self.inline_remaining -= 1;
                let output = TaskOutput::catching_panics(task);
                self.shared
                    .complete(ordinal, Slot::Output(Box::new(output)));
                continue;
            }
            let shared = Arc::clone(&self.shared);
            let budget = Arc::clone(self.runtime.budget());
            let run: Box<dyn FnOnce() -> Box<dyn Any + Send> + Send> =
                Box::new(move || Box::new(TaskOutput::catching_panics(task)));
            let submitted = self.runtime.pool().and_then(|pool| {
                pool.submit(ErasedJob {
                    ordinal,
                    shared,
                    budget,
                    run,
                })
            });
            if let Err(error) = submitted {
                // The task never reached a worker: record its failure at its
                // ordinal so it surfaces in order, and stop dispatching.
                self.exhausted = true;
                self.shared.complete(
                    ordinal,
                    Slot::Output(Box::new(TaskOutput::<T>::failed(T::default(), error))),
                );
            }
        }
    }

    fn stop(&mut self) {
        self.finished = true;
        self.shared.cancel();
    }

    /// Returns the next task result in logical order, or `None` after the
    /// last task.
    pub(crate) fn next_result(&mut self) -> Option<TaskOutput<T>> {
        if self.finished {
            return None;
        }
        self.fill();
        if self.next_emit >= self.dispatched {
            self.finished = true;
            return None;
        }
        let result = self
            .shared
            .take::<T>(self.next_emit, self.runtime.budget(), || {
                self.runtime.pool_alive()
            });
        self.next_emit += 1;
        match result {
            Ok(output) => {
                if output.error.is_some() {
                    self.stop();
                }
                Some(output)
            }
            Err(error) => {
                self.stop();
                Some(TaskOutput::failed(T::default(), error))
            }
        }
    }

    /// Runs every task and returns the values in logical order, or the first
    /// error in logical order.
    ///
    /// `source` must be finite: this collects until the source is exhausted.
    pub(crate) fn collect_all(mut self) -> Result<Vec<T>> {
        let mut values = Vec::new();
        while let Some(output) = self.next_result() {
            if let Some(error) = output.error {
                return Err(error);
            }
            values.push(output.value);
        }
        Ok(values)
    }
}

impl<T> Drop for OrderedTasks<T> {
    fn drop(&mut self) {
        self.shared.cancel();
    }
}

/// A batch stream backed by ordered tasks that each produce any number of
/// batches.
pub(crate) struct BatchTaskStream {
    tasks: OrderedTasks<Vec<Batch>>,
    ready: VecDeque<Batch>,
    pending_error: Option<Error>,
    finished: bool,
}

impl BatchTaskStream {
    /// Creates a stream over `source`; see [`OrderedTasks::new`] for
    /// `inline_tasks`.
    pub(crate) fn new(
        runtime: &Arc<Runtime>,
        inline_tasks: usize,
        source: TaskSource<Vec<Batch>>,
    ) -> Self {
        Self {
            tasks: OrderedTasks::new(Arc::clone(runtime), inline_tasks, source),
            ready: VecDeque::new(),
            pending_error: None,
            finished: false,
        }
    }
}

impl Iterator for BatchTaskStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(batch) = self.ready.pop_front() {
                return Some(Ok(batch));
            }
            if let Some(error) = self.pending_error.take() {
                self.finished = true;
                return Some(Err(error));
            }
            if self.finished {
                return None;
            }
            match self.tasks.next_result() {
                None => {
                    self.finished = true;
                    return None;
                }
                Some(output) => {
                    self.ready.extend(output.value);
                    self.pending_error = output.error;
                }
            }
        }
    }
}

/// Runs the slices of a morsel scan as tasks and concatenates their batches
/// in slice order.
///
/// Slices are large, so none of them run inline. A slice that fails after
/// producing batches keeps those batches: they are emitted before the error,
/// exactly as a serial scan would have produced them.
pub(crate) fn morsel_tasks(
    runtime: &Arc<Runtime>,
    mut source: Box<dyn sqlson_types::ScanMorselSource>,
) -> BatchTaskStream {
    let budget = Arc::clone(runtime.budget());
    let mut exhausted = false;
    let tasks: TaskSource<Vec<Batch>> = Box::new(move || {
        if exhausted {
            return None;
        }
        if let Err(error) = budget.check() {
            exhausted = true;
            return Some(Box::new(move || TaskOutput::failed(Vec::new(), error)));
        }
        match source.next_morsel() {
            Ok(None) => {
                exhausted = true;
                None
            }
            Ok(Some(morsel)) => {
                let budget = Arc::clone(&budget);
                Some(Box::new(move || drain_morsel(morsel.stream, &budget)))
            }
            Err(error) => {
                exhausted = true;
                Some(Box::new(move || TaskOutput::failed(Vec::new(), error)))
            }
        }
    });
    BatchTaskStream::new(runtime, 0, tasks)
}

fn drain_morsel(
    mut stream: Box<dyn sqlson_types::BatchStream>,
    budget: &ExecutionBudget,
) -> TaskOutput<Vec<Batch>> {
    TaskOutput::catching_panics(|| {
        let mut batches = Vec::new();
        for batch in stream.by_ref() {
            if let Err(error) = budget.check() {
                return TaskOutput::failed(batches, error);
            }
            match batch {
                Ok(batch) => batches.push(batch),
                Err(error) => return TaskOutput::failed(batches, error),
            }
        }
        TaskOutput::ok(batches)
    })
}

#[cfg(test)]
mod tests {

    use super::*;
    use sqlson_types::{BatchStream, Catalog, ScanRequest, Schema};

    struct EmptyCatalog;

    impl Catalog for EmptyCatalog {
        fn table_schema(&self, _table: &str) -> Result<Arc<Schema>> {
            Err(Error::semantic("no tables"))
        }

        fn table_names(&self) -> Result<Vec<String>> {
            Ok(Vec::new())
        }

        fn scan(&self, _table: &str, _projection: &[usize]) -> Result<Box<dyn BatchStream>> {
            Ok(Box::new(std::iter::empty()))
        }

        fn scan_morsels(
            &self,
            _table: &str,
            _request: &ScanRequest,
        ) -> Result<Option<Box<dyn sqlson_types::ScanMorselSource>>> {
            Ok(None)
        }
    }

    fn runtime(workers: usize) -> Arc<Runtime> {
        Runtime::with_config(
            Arc::new(EmptyCatalog),
            crate::ExecutionConfig::default().with_workers(workers),
        )
    }

    fn empty_batch(rows: usize) -> Batch {
        Batch::try_new(
            Arc::new(sqlson_types::Schema::new(vec![sqlson_types::Field::new(
                "v",
                sqlson_types::DataType::Null,
                true,
            )])),
            vec![sqlson_types::Array::Null(rows)],
        )
        .unwrap()
    }

    /// Tasks that each sleep a decreasing time, so completion order is the
    /// reverse of submission order.
    #[test]
    fn results_are_released_in_submission_order() {
        let runtime = runtime(4);
        let mut remaining = 8u64;
        let source: TaskSource<Vec<u64>> = Box::new(move || {
            let index = remaining;
            if index == 0 {
                return None;
            }
            remaining -= 1;
            Some(Box::new(move || {
                std::thread::sleep(Duration::from_millis(20 * index));
                TaskOutput::ok(vec![index])
            }) as Task<Vec<u64>>)
        });
        let values = OrderedTasks::<Vec<u64>>::new(runtime, 0, source)
            .collect_all()
            .unwrap();
        let flattened: Vec<u64> = values.into_iter().flatten().collect();
        assert_eq!(flattened, (1..=8).rev().collect::<Vec<_>>());
    }

    #[test]
    fn first_error_in_logical_order_wins_and_stops_later_tasks() {
        let runtime = runtime(4);
        let mut index = 0u64;
        let source: TaskSource<Vec<u64>> = Box::new(move || {
            let current = index;
            index += 1;
            if current >= 6 {
                return None;
            }
            Some(Box::new(move || {
                // Task 3 fails late, after tasks 4 and 5 have long finished;
                // neither their values nor their errors may be emitted.
                std::thread::sleep(Duration::from_millis(if current == 3 { 60 } else { 5 }));
                if current == 3 {
                    TaskOutput::failed(vec![3], Error::semantic("third failed"))
                } else if current == 5 {
                    TaskOutput::failed(vec![5], Error::semantic("fifth failed too"))
                } else {
                    TaskOutput::ok(vec![current])
                }
            }) as Task<Vec<u64>>)
        });
        let mut tasks = OrderedTasks::<Vec<u64>>::new(runtime, 0, source);
        assert_eq!(tasks.next_result().unwrap().value, vec![0]);
        assert_eq!(tasks.next_result().unwrap().value, vec![1]);
        assert_eq!(tasks.next_result().unwrap().value, vec![2]);
        let failed = tasks.next_result().unwrap();
        assert_eq!(failed.value, vec![3], "output before the error is retained");
        assert_eq!(
            failed.error.unwrap().to_string(),
            "semantic error: third failed"
        );
        assert!(tasks.next_result().is_none());
    }

    #[test]
    fn inline_tasks_run_on_the_calling_thread_without_starting_the_pool() {
        let runtime = runtime(4);
        let mut remaining = 3u64;
        let source: TaskSource<Vec<u64>> = Box::new(move || {
            if remaining == 0 {
                return None;
            }
            remaining -= 1;
            assert!(!in_worker());
            Some(Box::new(move || TaskOutput::ok(vec![remaining])) as Task<Vec<u64>>)
        });
        let values = OrderedTasks::<Vec<u64>>::new(Arc::clone(&runtime), 3, source)
            .collect_all()
            .unwrap();
        assert_eq!(values, vec![vec![2], vec![1], vec![0]]);
        assert!(
            !runtime.pool_started(),
            "inline tasks must not start the pool"
        );
    }

    #[test]
    fn tasks_see_the_worker_scope() {
        let runtime = runtime(2);
        let source: TaskSource<bool> =
            Box::new(|| Some(Box::new(|| TaskOutput::ok(in_worker())) as Task<bool>));
        let mut tasks = OrderedTasks::<bool>::new(runtime, 0, source);
        assert!(
            tasks.next_result().unwrap().value,
            "a dispatched task runs inside the worker scope"
        );
        tasks.stop();
    }

    #[test]
    fn a_panicking_task_becomes_an_error() {
        let runtime = runtime(2);
        let source: TaskSource<Vec<u64>> = Box::new(|| {
            Some(Box::new(|| -> TaskOutput<Vec<u64>> { panic!("boom") }) as Task<Vec<u64>>)
        });
        let error = OrderedTasks::<Vec<u64>>::new(runtime, 0, source)
            .collect_all()
            .unwrap_err();
        assert!(
            error.to_string().contains("query worker panicked: boom"),
            "{error}"
        );
    }

    #[test]
    fn dropping_a_collector_cancels_outstanding_tasks() {
        let runtime = runtime(2);
        let source: TaskSource<Vec<u64>> = Box::new(|| {
            Some(Box::new(|| {
                std::thread::sleep(Duration::from_millis(30));
                TaskOutput::ok(Vec::new())
            }) as Task<Vec<u64>>)
        });
        let mut tasks = OrderedTasks::<Vec<u64>>::new(Arc::clone(&runtime), 0, source);
        tasks.fill();
        assert_eq!(tasks.dispatched, tasks.max_in_flight);
        let shared = Arc::clone(&tasks.shared);
        drop(tasks);
        assert!(shared.is_cancelled());
        // The pool stays alive for the next user and has no stale jobs.
        let pool = runtime.pool().unwrap();
        assert!(pool.is_alive());
        let mut quick_tasks = 1u64;
        let quick: TaskSource<u8> = Box::new(move || {
            if quick_tasks == 0 {
                return None;
            }
            quick_tasks -= 1;
            Some(Box::new(|| TaskOutput::ok(1u8)) as Task<u8>)
        });
        assert_eq!(
            OrderedTasks::<u8>::new(Arc::clone(&runtime), 0, quick)
                .collect_all()
                .unwrap(),
            vec![1]
        );
    }

    #[test]
    fn batch_stream_flattens_results_and_defers_errors() {
        let runtime = runtime(2);
        // Tasks are numbered 2, 1, 0 in submission order.
        let mut remaining = 3u64;
        let source: TaskSource<Vec<Batch>> = Box::new(move || {
            if remaining == 0 {
                return None;
            }
            remaining -= 1;
            let current = remaining;
            Some(Box::new(move || {
                if current == 1 {
                    return TaskOutput::failed(vec![empty_batch(1)], Error::semantic("bad slice"));
                }
                TaskOutput::ok(vec![empty_batch(current as usize)])
            }) as Task<Vec<Batch>>)
        });
        let mut stream = BatchTaskStream::new(&runtime, 0, source);
        assert_eq!(stream.next().unwrap().unwrap().num_rows(), 2);
        assert_eq!(stream.next().unwrap().unwrap().num_rows(), 1);
        let error = stream.next().unwrap().unwrap_err();
        assert_eq!(error.to_string(), "semantic error: bad slice");
        assert!(stream.next().is_none());
    }

    #[test]
    fn many_empty_tasks_do_not_overflow_the_stack() {
        let runtime = runtime(2);
        let mut remaining = 20_000u64;
        let source: TaskSource<Vec<Batch>> = Box::new(move || {
            if remaining == 0 {
                return None;
            }
            remaining -= 1;
            Some(Box::new(|| TaskOutput::ok(Vec::new())) as Task<Vec<Batch>>)
        });
        let mut stream = BatchTaskStream::new(&runtime, 0, source);
        assert!(stream.next().is_none());
    }
}
