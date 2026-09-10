use std::cell::RefCell;
use std::marker::PhantomData;
use std::rc::Rc;

use cognivium_common::{Result, StableError};

use crate::{IoClass, WorkloadId};

thread_local! {
    static CONTEXTS: RefCell<ContextStack> = RefCell::new(ContextStack::default());
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IoContext {
    pub class: IoClass,
    pub workload: WorkloadId,
}

impl IoContext {
    pub const fn new(class: IoClass, workload: WorkloadId) -> Self {
        Self { class, workload }
    }

    pub const fn commit_recovery() -> Self {
        Self::new(IoClass::CommitRecovery, WorkloadId(0))
    }

    pub const fn interactive(workload: WorkloadId) -> Self {
        Self::new(IoClass::Interactive, workload)
    }

    pub const fn maintenance() -> Self {
        Self::new(IoClass::Maintenance, WorkloadId(0))
    }

    pub const fn bulk() -> Self {
        Self::new(IoClass::Bulk, WorkloadId(0))
    }

    /// Installs this context only for the current synchronous thread. The
    /// non-Send guard restores nesting on normal return and unwind.
    pub fn enter(self) -> Result<IoContextGuard> {
        CONTEXTS.with(|contexts| {
            let mut contexts = contexts.try_borrow_mut().map_err(|_| context_error())?;
            let id = contexts.next_id.checked_add(1).ok_or_else(|| {
                StableError::new("IO_CONTEXT_EXHAUSTED", "I/O context identifier exhausted")
            })?;
            contexts.next_id = id;
            contexts.entries.push((id, self));
            Ok(IoContextGuard {
                id,
                _not_send: PhantomData,
            })
        })
    }
}

impl Default for IoContext {
    fn default() -> Self {
        Self::interactive(WorkloadId(0))
    }
}

#[derive(Debug)]
pub struct IoContextGuard {
    id: u64,
    _not_send: PhantomData<Rc<()>>,
}

impl Drop for IoContextGuard {
    fn drop(&mut self) {
        CONTEXTS.with(|contexts| {
            let Ok(mut contexts) = contexts.try_borrow_mut() else {
                return;
            };
            if let Some(index) = contexts.entries.iter().position(|(id, _)| *id == self.id) {
                contexts.entries.remove(index);
            }
        });
    }
}

#[derive(Debug, Default)]
struct ContextStack {
    next_id: u64,
    entries: Vec<(u64, IoContext)>,
}

pub fn current_io_context() -> IoContext {
    current_io_context_or(IoContext::default())
}

pub fn current_io_context_or(fallback: IoContext) -> IoContext {
    CONTEXTS.with(|contexts| {
        contexts
            .try_borrow()
            .ok()
            .and_then(|contexts| contexts.entries.last().map(|(_, context)| *context))
            .unwrap_or(fallback)
    })
}

fn context_error() -> StableError {
    StableError::new(
        "IO_CONTEXT_STATE",
        "current thread I/O context is already mutably borrowed",
    )
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;

    #[test]
    fn nested_out_of_order_and_unwind_scopes_restore_context() {
        assert_eq!(current_io_context(), IoContext::default());
        assert_eq!(
            current_io_context_or(IoContext::maintenance()),
            IoContext::maintenance()
        );
        let outer = IoContext::maintenance().enter().unwrap();
        assert_eq!(current_io_context(), IoContext::maintenance());
        assert_eq!(
            current_io_context_or(IoContext::bulk()),
            IoContext::maintenance()
        );
        let inner = IoContext::bulk().enter().unwrap();
        assert_eq!(current_io_context(), IoContext::bulk());
        drop(outer);
        assert_eq!(current_io_context(), IoContext::bulk());
        drop(inner);
        assert_eq!(current_io_context(), IoContext::default());

        let _ = catch_unwind(AssertUnwindSafe(|| {
            let _scope = IoContext::commit_recovery().enter().unwrap();
            assert_eq!(current_io_context(), IoContext::commit_recovery());
            panic!("injected unwind");
        }));
        assert_eq!(current_io_context(), IoContext::default());
    }

    #[test]
    fn contexts_are_thread_local() {
        let _scope = IoContext::maintenance().enter().unwrap();
        let child = std::thread::spawn(current_io_context).join().unwrap();
        assert_eq!(child, IoContext::default());
        assert_eq!(current_io_context(), IoContext::maintenance());
    }
}
