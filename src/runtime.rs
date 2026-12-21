use pyo3::exceptions::{PyRuntimeError, PyStopIteration, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyList};
use crate::reactor::Reactor;
use std::sync::{Arc, Mutex, MutexGuard};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::{self, ThreadId};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

#[pyclass]
pub(crate) struct Trap {
    kind: u8,
    delay: f64,
    group: usize,
}

#[pymethods]
impl Trap {
    #[new]
    #[pyo3(signature = (kind, delay=0.0, group=0))]
    fn new(kind: u8, delay: f64, group: usize) -> Self {
        Self { kind, delay, group }
    }
}

#[pyclass]
#[derive(Default)]
pub(crate) struct WaitQueue {
    tasks: VecDeque<usize>,
}

#[pymethods]
impl WaitQueue {
    #[new]
    fn new() -> Self {
        Self::default()
    }

    fn push(&mut self, task: usize) {
        self.tasks.push_back(task);
    }

    fn pop(&mut self) -> Option<usize> {
        self.tasks.pop_front()
    }

    fn remove(&mut self, task: usize) {
        self.tasks.retain(|&id| id != task);
    }

    fn __len__(&self) -> usize {
        self.tasks.len()
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Status {
    Ready,
    Running,
    Sleeping,
    Parked,
    Joining(usize),
}

struct Task {
    coro: Py<PyAny>,
    send: Py<PyAny>,
    context_run: Py<PyAny>,
    scopes: Vec<usize>,
    nursery: Option<usize>,
    status: Status,
    started: bool,
    generation: usize,
    join_group: Option<usize>,
    shield_next: bool,
    park_cancel: Option<usize>,
    io_wait: Option<(i32, bool)>,
    io_closed: bool,
}

struct Scope {
    cancelled: bool,
    shield: bool,
    active: bool,
    deadline_generation: usize,
    children: usize,
    waiter: Option<usize>,
    errors: Vec<Py<PyAny>>,
}

// Only the loop resolves scope ancestry. The worker reads one scope id
// without touching scheduler state, even while the loop is blocked in I/O.
#[pyclass(frozen)]
struct WorkerCancellation {
    scope: Arc<AtomicUsize>,
}

thread_local! {
    static WORKER_CANCEL: std::cell::RefCell<Option<Arc<AtomicUsize>>> =
        const { std::cell::RefCell::new(None) };
}

#[pymethods]
impl WorkerCancellation {
    fn attach(&self) {
        WORKER_CANCEL.set(Some(Arc::clone(&self.scope)));
    }

    fn clear(&self) {
        WORKER_CANCEL.set(None);
    }
}

/// Raise Cancelled if the task that started this worker was cancelled.
#[pyfunction]
pub(crate) fn check_cancelled(py: Python<'_>) -> PyResult<()> {
    let id = WORKER_CANCEL.with_borrow(|slot| -> PyResult<usize> {
        let scope = slot.as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("expected a Trior worker thread"))?;
        Ok(scope.load(Ordering::Relaxed))
    })?;
    if id == usize::MAX {
        return Ok(());
    }
    // Construct the Python exception only after releasing the TLS borrow.
    let cancelled = py.import("trior")?.getattr("Cancelled")?.call1((id,))?;
    Err(PyErr::from_value(cancelled))
}

struct WorkerCheck {
    task: usize,
    snapshot: Arc<AtomicUsize>,
    in_callback: bool,
}

#[derive(Default)]
struct State {
    // Track delivery at the private worker wait scope.
    worker_checks: HashMap<usize, WorkerCheck>,
    tasks: HashMap<usize, Task>,
    next_task: usize,
    scopes: HashMap<usize, Scope>,
    next_scope: usize,
    ready: VecDeque<usize>,
    timers: BinaryHeap<Reverse<(Instant, usize, usize)>>,
    deadlines: BinaryHeap<Reverse<(Instant, usize, usize)>>,
    current: Option<usize>,
    root: Option<PyResult<Py<PyAny>>>,
    reactor: Reactor,
    startup_members: HashMap<usize, HashSet<usize>>,
}

impl State {
    fn compact_heaps(&mut self) {
        if self.timers.len() > self.tasks.len().saturating_mul(2) + 64 {
            self.timers.retain(|Reverse((_, id, generation))| {
                self.tasks.get(id).is_some_and(|task| {
                    task.status == Status::Sleeping && task.generation == *generation
                })
            });
        }
        if self.deadlines.len() > self.scopes.len().saturating_mul(2) + 64 {
            self.deadlines.retain(|Reverse((_, id, generation))| {
                self.scopes.get(id).is_some_and(|scope| {
                    !scope.cancelled && scope.deadline_generation == *generation
                })
            });
        }
    }

    fn task(&self, id: usize) -> &Task {
        self.tasks.get(&id).expect("task exists")
    }

    fn task_mut(&mut self, id: usize) -> &mut Task {
        self.tasks.get_mut(&id).expect("task exists")
    }

    fn current(&self) -> PyResult<usize> {
        self.current.ok_or_else(|| PyRuntimeError::new_err("outside running task"))
    }

    fn effective_cancel(&self, id: usize) -> Option<usize> {
        Self::cancel_for(&self.scopes, &self.task(id).scopes)
    }

    fn cancel_for(scopes: &HashMap<usize, Scope>, stack: &[usize]) -> Option<usize> {
        let mut selected = None;
        for &scope in stack.iter().rev() {
            let entry = &scopes[&scope];
            if entry.cancelled {
                selected = Some(scope);
            }
            if entry.shield {
                break;
            }
        }
        selected
    }

    fn enqueue(&mut self, id: usize) {
        let task = self.task_mut(id);
        task.status = Status::Ready;
        task.generation += 1;
        self.ready.push_back(id);
    }

    fn clear_io(&mut self, id: usize) {
        if let Some((fd, write)) = self.task_mut(id).io_wait.take() {
            self.reactor.remove(fd, write, id);
        }
    }

    fn deliver_io(&mut self, ready: Vec<(usize, bool)>) {
        for (id, closed) in ready {
            if self.tasks.get(&id).is_some_and(|t| t.status == Status::Parked) {
                let task = self.task_mut(id);
                task.io_wait = None;
                task.io_closed = closed;
                task.shield_next = true;
                self.enqueue(id);
            }
        }
    }

    fn cancel(&mut self, scope: usize) {
        self.scopes.get_mut(&scope).unwrap().cancelled = true;
        self.wake_cancelled();
    }

    fn notify_cancelled_workers(&self) {
        for (&wait, check) in &self.worker_checks {
            if check.in_callback {
                continue;
            }
            let snapshot = &check.snapshot;
            // Ignore the internal wait shield and any nested callback scope.
            // Nursery.start can change the prefix while the worker is running.
            let stack = &self.task(check.task).scopes;
            let end = stack.iter().position(|&id| id == wait).expect("active worker wait");
            // Trio keeps the first cancellation delivered to this job even
            // if the caller later enables a shield. Only the loop writes.
            if snapshot.load(Ordering::Relaxed) == usize::MAX {
                if let Some(scope) = Self::cancel_for(&self.scopes, &stack[..end]) {
                    snapshot.store(scope, Ordering::Relaxed);
                }
            }
        }
    }

    fn wake_cancelled(&mut self) {
        self.notify_cancelled_workers();
        let cancelled: Vec<_> = self.tasks.iter()
            .filter(|(_, task)| matches!(task.status, Status::Sleeping | Status::Parked))
            .filter_map(|(&id, _)| self.effective_cancel(id).map(|scope| (id, scope)))
            .collect();
        for (id, scope) in cancelled {
            if self.task(id).status == Status::Parked {
                self.task_mut(id).park_cancel = Some(scope);
                self.clear_io(id);
            }
            self.enqueue(id);
        }
    }

    fn set_deadline(&mut self, scope: usize, deadline: Option<Instant>) {
        let entry = self.scopes.get_mut(&scope).unwrap();
        entry.deadline_generation += 1;
        if !entry.active || entry.cancelled {
            return;
        }
        if let Some(deadline) = deadline {
            if deadline <= Instant::now() {
                self.cancel(scope);
            } else {
                self.deadlines.push(Reverse((deadline, scope, entry.deadline_generation)));
            }
        }
        self.compact_heaps();
    }

    fn expire_deadlines(&mut self) {
        let now = Instant::now();
        let mut changed = false;
        while let Some(&Reverse((deadline, id, generation))) = self.deadlines.peek() {
            let valid = self.scopes.get(&id).is_some_and(|scope| {
                scope.active && !scope.cancelled && scope.deadline_generation == generation
            });
            if valid && deadline > now {
                break;
            }
            self.deadlines.pop();
            if valid {
                self.scopes.get_mut(&id).unwrap().cancelled = true;
                changed = true;
            }
        }
        if changed {
            self.wake_cancelled();
        }
    }

    fn spawn(&mut self, py: Python<'_>, coro: Py<PyAny>, context: Py<PyAny>, nursery: Option<usize>, scopes: Vec<usize>) -> PyResult<()> {
        let id = self.next_task;
        self.next_task += 1;
        let send = coro.bind(py).getattr("send")?.unbind();
        let context_run = context.bind(py).getattr("run")?.unbind();
        if !self.startup_members.is_empty() {
            for scope in &scopes {
                if let Some(members) = self.startup_members.get_mut(scope) {
                    members.insert(id);
                }
            }
        }
        self.tasks.insert(id, Task {
            coro, send, context_run, nursery, scopes, status: Status::Ready, started: false, generation: 0,
            join_group: None,
            shield_next: false,
            park_cancel: None,
            io_wait: None,
            io_closed: false,
        });
        if let Some(group) = nursery {
            self.scopes.get_mut(&group).unwrap().children += 1;
        }
        self.ready.push_back(id);
        Ok(())
    }

    fn wake_timers(&mut self) {
        let now = Instant::now();
        while let Some(&Reverse((deadline, id, generation))) = self.timers.peek() {
            let valid = self.tasks.get(&id).is_some_and(|task| {
                task.status == Status::Sleeping && task.generation == generation
            });
            if valid && deadline > now {
                break;
            }
            self.timers.pop();
            if valid {
                self.enqueue(id);
            }
        }
    }
}

// A traceback cycle can release the last Python reference in a worker's GC.
// Permit destruction there while keeping all scheduler operations loop-local.
#[pyclass]
pub(crate) struct Runtime {
    state: Mutex<State>,
    owner: ThreadId,
    origin: Instant,
}

impl Runtime {
    fn check_owner(&self) -> PyResult<()> {
        if self.owner != thread::current().id() {
            return Err(PyRuntimeError::new_err("runtime belongs to another thread"));
        }
        Ok(())
    }

    fn state(&self) -> PyResult<MutexGuard<'_, State>> {
        self.check_owner()?;
        self.state.try_lock().map_err(|_| PyRuntimeError::new_err("runtime is busy"))
    }

    fn deadline_instant(&self, deadline: f64) -> PyResult<Option<Instant>> {
        if deadline.is_nan() {
            return Err(PyValueError::new_err("deadline must not be NaN"));
        }
        if deadline == f64::INFINITY {
            return Ok(None);
        }
        if deadline <= 0.0 {
            return Ok(Some(self.origin));
        }
        let duration = Duration::try_from_secs_f64(deadline)
            .map_err(|_| PyValueError::new_err("invalid deadline"))?;
        Ok(Some(self.origin.checked_add(duration)
            .ok_or_else(|| PyValueError::new_err("deadline overflow"))?))
    }
}

#[pymethods]
impl Runtime {
    #[new]
    fn new() -> Self {
        Self { state: Mutex::default(), owner: thread::current().id(), origin: Instant::now() }
    }

    fn current_time(&self) -> PyResult<f64> {
        self.check_owner()?;
        Ok(self.origin.elapsed().as_secs_f64())
    }

    fn current_task_id(&self) -> PyResult<usize> {
        self.state()?.current()
    }

    fn wake_parked(&self, id: usize) -> PyResult<bool> {
        let mut state = self.state()?;
        if !state.tasks.get(&id).is_some_and(|task| task.status == Status::Parked) {
            return Ok(false);
        }
        state.task_mut(id).shield_next = true;
        state.enqueue(id);
        Ok(true)
    }

    fn register_io(&self, fd: i32, write: bool) -> PyResult<bool> {
        let mut state = self.state()?;
        let id = state.current()?;
        if state.reactor.register(fd, write, id)? {
            state.task_mut(id).io_wait = Some((fd, write));
            state.task_mut(id).io_closed = false;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn unregister_io(&self) -> PyResult<()> {
        let mut state = self.state()?;
        let id = state.current()?;
        state.clear_io(id);
        Ok(())
    }

    fn io_closed(&self) -> PyResult<bool> {
        let state = self.state()?;
        Ok(state.task(state.current()?).io_closed)
    }

    fn notify_closing(&self, fd: i32) -> PyResult<()> {
        let mut state = self.state()?;
        let ready = state.reactor.close(fd).into_iter().map(|id| (id, true)).collect();
        state.deliver_io(ready);
        Ok(())
    }

    fn resource_counts(&self) -> PyResult<(usize, usize, usize, usize)> {
        let state = self.state()?;
        Ok((state.tasks.len(), state.scopes.len(), state.timers.len(), state.deadlines.len()))
    }

    fn open_scope(&self, shield: bool, deadline: f64) -> PyResult<usize> {
        let deadline = self.deadline_instant(deadline)?;
        let mut state = self.state()?;
        let task = state.current()?;
        let scope = state.next_scope;
        state.next_scope += 1;
        state.scopes.insert(scope, Scope { cancelled: false, shield, active: true, deadline_generation: 0, children: 0, waiter: None, errors: Vec::new() });
        state.task_mut(task).scopes.push(scope);
        if deadline.is_some() {
            state.set_deadline(scope, deadline);
        }
        Ok(scope)
    }

    fn set_deadline(&self, scope: usize, deadline: f64) -> PyResult<()> {
        let deadline = self.deadline_instant(deadline)?;
        self.state()?.set_deadline(scope, deadline);
        Ok(())
    }

    fn set_shield(&self, scope: usize, shield: bool) -> PyResult<()> {
        let mut state = self.state()?;
        state.scopes.get_mut(&scope).unwrap().shield = shield;
        if !shield {
            state.wake_cancelled();
        }
        Ok(())
    }

    fn close_scope(&self, scope: usize) -> PyResult<bool> {
        let mut state = self.state()?;
        let task = state.current()?;
        if state.task(task).scopes.last() != Some(&scope) || state.scopes[&scope].children != 0 {
            return Err(PyRuntimeError::new_err("scope closed out of order"));
        }
        if !state.worker_checks.is_empty() {
            state.worker_checks.remove(&scope);
        }
        state.task_mut(task).scopes.pop();
        state.startup_members.remove(&scope);
        let entry = state.scopes.remove(&scope).unwrap();
        let cancelled = entry.cancelled;
        drop(state);
        drop(entry);
        Ok(cancelled)
    }

    fn cancel(&self, scope: usize) -> PyResult<()> {
        self.state()?.cancel(scope);
        Ok(())
    }

    fn cancelled(&self, scope: usize) -> PyResult<bool> {
        Ok(self.state()?.scopes[&scope].cancelled)
    }

    // While the host is running a callback, cancellation belongs to its
    // checkpoints. Only publish what is still visible on return to the wait.
    fn worker_callback(&self, wait: usize, active: bool) -> PyResult<()> {
        let mut state = self.state()?;
        let task = state.current()?;
        let (last, outer) = state.task(task).scopes.split_last()
            .ok_or_else(|| PyRuntimeError::new_err("missing worker wait scope"))?;
        if *last != wait || !state.worker_checks.contains_key(&wait) {
            return Err(PyRuntimeError::new_err("invalid worker wait scope"));
        }
        let cancelled = if active { None } else { State::cancel_for(&state.scopes, outer) };
        let check = state.worker_checks.get_mut(&wait).unwrap();
        check.in_callback = active;
        if let Some(scope) = cancelled {
            if check.snapshot.load(Ordering::Relaxed) == usize::MAX {
                check.snapshot.store(scope, Ordering::Relaxed);
            }
        }
        state.scopes.get_mut(&wait).unwrap().shield = !active;
        Ok(())
    }

    fn worker_cancellation(&self) -> PyResult<WorkerCancellation> {
        let mut state = self.state()?;
        let task = state.current()?;
        let (wait, outer) = state.task(task).scopes.split_last()
            .ok_or_else(|| PyRuntimeError::new_err("missing worker wait scope"))?;
        let wait = *wait;
        let cancelled = State::cancel_for(&state.scopes, outer);
        let scope = Arc::new(AtomicUsize::new(cancelled.unwrap_or(usize::MAX)));
        state.worker_checks.insert(wait, WorkerCheck {
            task, snapshot: Arc::clone(&scope), in_callback: false,
        });
        Ok(WorkerCancellation { scope })
    }

    fn is_cancelled(&self) -> PyResult<bool> {
        let state = self.state()?;
        Ok(state.effective_cancel(state.current()?).is_some())
    }

    fn spawn(&self, py: Python<'_>, group: usize, coro: Py<PyAny>, context: Py<PyAny>) -> PyResult<()> {
        let mut state = self.state()?;
        let task = state.current()?;
        let mut scopes = state.task(task).scopes.clone();
        let end = scopes.iter().position(|&id| id == group)
            .ok_or_else(|| PyRuntimeError::new_err("nursery is not active in current task"))?;
        scopes.truncate(end + 1);
        state.spawn(py, coro, context, Some(group), scopes)
    }

    fn begin_start(&self, source: usize, target: usize) -> PyResult<()> {
        let mut state = self.state()?;
        let current = state.current()?;
        if !state.task(current).scopes.contains(&target) {
            return Err(PyRuntimeError::new_err("target nursery is not an ancestor"));
        }
        state.startup_members.insert(source, HashSet::new());
        Ok(())
    }

    // Move the provisional start() nursery's child subtree to its final nursery.
    // The starter retains its own scope stack; descendants retain inner scopes.
    fn finish_start(&self, source: usize, target: usize, starter: usize) -> PyResult<bool> {
        let mut state = self.state()?;
        let parent = state.tasks.get(&starter)
            .ok_or_else(|| PyRuntimeError::new_err("starter no longer active"))?;
        let end = parent.scopes.iter().position(|&scope| scope == target)
            .ok_or_else(|| PyRuntimeError::new_err("target nursery is not an ancestor"))?;
        let prefix = parent.scopes[..=end].to_vec();
        if !parent.scopes.contains(&source) || !state.scopes.contains_key(&source) {
            return Err(PyRuntimeError::new_err("startup nursery is closed"));
        }
        if state.effective_cancel(starter).is_some() {
            return Ok(false);
        }
        let current = state.current()?;
        if current == starter || !state.task(current).scopes.contains(&source) {
            return Err(PyRuntimeError::new_err("started() outside the startup subtree"));
        }
        let ids: Vec<_> = state.startup_members.get(&source)
            .ok_or_else(|| PyRuntimeError::new_err("startup registration is closed"))?
            .iter().copied().collect();
        let mut moved = 0;
        for &id in &ids {
            let original = state.task(id).scopes.clone();
            let pos = original.iter().position(|&scope| scope == source).unwrap();
            let mut scopes = prefix.clone();
            scopes.extend_from_slice(&original[pos + 1..]);
            for scope in &original[..=pos] {
                if let Some(members) = state.startup_members.get_mut(scope) {
                    members.remove(&id);
                }
            }
            for scope in &prefix {
                if let Some(members) = state.startup_members.get_mut(scope) {
                    members.insert(id);
                }
            }
            let task = state.task_mut(id);
            task.scopes = scopes;
            if task.nursery == Some(source) {
                task.nursery = Some(target);
                moved += 1;
            }
        }
        let old = state.scopes.get_mut(&source).unwrap();
        old.children -= moved;
        let waiter = if old.children == 0 { old.waiter } else { None };
        state.scopes.get_mut(&target).unwrap().children += moved;
        if let Some(waiter) = waiter {
            state.enqueue(waiter);
        }
        state.notify_cancelled_workers();
        // Only this transferred subtree could have gained cancellation.
        for id in ids {
            if matches!(state.task(id).status, Status::Sleeping | Status::Parked) {
                if let Some(scope) = state.effective_cancel(id) {
                    if state.task(id).status == Status::Parked {
                        state.task_mut(id).park_cancel = Some(scope);
                        state.clear_io(id);
                    }
                    state.enqueue(id);
                }
            }
        }
        Ok(true)
    }

    fn errors(&self, py: Python<'_>, group: usize) -> PyResult<Py<PyAny>> {
        let errors = std::mem::take(&mut self.state()?.scopes.get_mut(&group).unwrap().errors);
        Ok(PyList::new(py, errors)?.into_any().unbind())
    }

    fn run(&self, py: Python<'_>, coro: Py<PyAny>, context: Py<PyAny>, cancelled: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        self.state()?.spawn(py, coro, context, None, Vec::new())?;
        let mut steps = 0usize;
        loop {
            let mut state = self.state()?;
            let next = {
                if let Some(result) = state.root.take() {
                    return result;
                }
                state.expire_deadlines();
                state.wake_timers();
                state.compact_heaps();
                if !state.reactor.is_empty() && steps >= 64 {
                    let ready = state.reactor.wait(Some(Duration::ZERO))?;
                    state.deliver_io(ready);
                    steps = 0;
                }
                state.ready.pop_front()
            };
            let Some(id) = next else {
                let deadline = {
                    [state.timers.peek().map(|entry| entry.0.0),
                     state.deadlines.peek().map(|entry| entry.0.0)]
                        .into_iter().flatten().min()
                };
                {
                    if !state.reactor.is_empty() {
                        let timeout = deadline.map(|d| d.saturating_duration_since(Instant::now()));
                        let reactor = &mut state.reactor;
                        let ready = py.detach(|| reactor.wait(timeout))?;
                        state.expire_deadlines();
                        state.deliver_io(ready);
                        steps = 0;
                        continue;
                    }
                }
                let Some(deadline) = deadline else {
                    return Err(PyRuntimeError::new_err("deadlocked runtime"));
                };
                py.detach(|| std::thread::sleep(deadline.saturating_duration_since(Instant::now())));
                continue;
            };
            steps = steps.saturating_add(1);
            let (coro, send, context_run, cancellation) = {
                let state = &mut *state;
                let task = state.tasks.get_mut(&id).expect("task exists");
                let join_group = task.join_group;
                let cancellation = if task.shield_next {
                    None
                } else if let Some(scope) = task.park_cancel {
                    Some(scope)
                } else if task.started && join_group.is_none() {
                    State::cancel_for(&state.scopes, &task.scopes)
                } else {
                    None
                };
                task.status = Status::Running;
                task.started = true;
                let coro = task.coro.clone_ref(py);
                let send = task.send.clone_ref(py);
                let context_run = task.context_run.clone_ref(py);
                task.join_group = None;
                task.shield_next = false;
                task.park_cancel = None;
                if let Some(group) = join_group {
                    state.scopes.get_mut(&group).unwrap().waiter = None;
                }
                state.current = Some(id);
                (coro, send, context_run, cancellation)
            };
            drop(state);
            // Nursery joins are shielded until their children are finished.
            // A join is resumed normally, then the Python nursery propagates
            // the original exception or checks cancellation after cleanup.
            let coroutine = coro.bind(py);
            let context_run = context_run.bind(py);
            let result = if let Some(scope) = cancellation {
                let exception = cancelled.call1((scope,))?;
                context_run.call1((coroutine.getattr("throw")?, exception))
            } else {
                context_run.call1((send, py.None()))
            };
            let mut state = self.state()?;
            state.current = None;
            match result {
                Ok(value) => {
                    let trap = value.extract::<PyRef<'_, Trap>>()
                        .map_err(|_| PyRuntimeError::new_err("unsupported awaitable"))?;
                    match trap.kind {
                        0 => state.enqueue(id),
                        1 => {
                            if state.effective_cancel(id).is_some() || trap.delay <= 0.0 {
                                state.enqueue(id);
                            } else {
                                let task = state.task_mut(id);
                                task.status = Status::Sleeping;
                                task.generation += 1;
                                let generation = task.generation;
                                if trap.delay.is_finite() {
                                    let duration = Duration::try_from_secs_f64(trap.delay)
                                        .map_err(|_| PyValueError::new_err("invalid sleep duration"))?;
                                    let deadline = Instant::now().checked_add(duration)
                                        .ok_or_else(|| PyValueError::new_err("sleep duration overflow"))?;
                                    state.timers.push(Reverse((deadline, id, generation)));
                                }
                            }
                        }
                        2 => {
                            state.task_mut(id).join_group = Some(trap.group);
                            let scope = state.scopes.get_mut(&trap.group).unwrap();
                            scope.waiter = Some(id);
                            if scope.children == 0 {
                                state.enqueue(id);
                            } else {
                                state.task_mut(id).status = Status::Joining(trap.group);
                            }
                        }
                        3 => {
                            if let Some(scope) = state.effective_cancel(id) {
                                state.task_mut(id).park_cancel = Some(scope);
                                state.clear_io(id);
                                state.enqueue(id);
                            } else {
                                state.task_mut(id).status = Status::Parked;
                            }
                        }
                        4 => {
                            state.task_mut(id).shield_next = true;
                            state.enqueue(id);
                        }
                        _ => return Err(PyRuntimeError::new_err("unknown trap")),
                    }
                }
                Err(error) => {
                    let result = if error.is_instance_of::<PyStopIteration>(py) {
                        Ok(error.value(py).getattr("value")?.unbind())
                    } else {
                        Err(error)
                    };
                    let task = state.tasks.remove(&id).expect("task exists");
                    if !state.startup_members.is_empty() {
                        for scope in &task.scopes {
                            if let Some(members) = state.startup_members.get_mut(scope) {
                                members.remove(&id);
                            }
                        }
                    }
                    if let Some(group) = task.nursery {
                        if let Err(error) = result {
                            if !error.value(py).is_instance(cancelled)? {
                                state.scopes.get_mut(&group).unwrap().errors.push(error.into_value(py).into_any());
                                state.cancel(group);
                            }
                        }
                        let scope = state.scopes.get_mut(&group).unwrap();
                        scope.children -= 1;
                        if scope.children == 0 {
                            if let Some(waiter) = scope.waiter {
                                state.enqueue(waiter);
                            }
                        }
                    } else {
                        state.root = Some(result);
                    }
                    drop(state);
                    drop(task);
                }
            }
        }
    }
}
