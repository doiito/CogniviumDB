//! Internal metadata, bound to the original data witness. Native B must still
//! authorize each entire Observation before accessing its business payload.
use super::*;
use cognivium_common::Retained;
use std::sync::atomic::{AtomicU8, Ordering};

const OPEN: u8 = 0;
const BUSY: u8 = 1;
const FENCED: u8 = 2;

pub(in crate::engine) struct ReviewDirectoryOptions<'a> {
    pub status: ObservationStatus,
    pub first_created_at: i64,
    pub last_created_at: i64,
    pub after: Option<&'a str>,
    pub max_rows: usize,
    pub max_scanned_ids: usize,
    pub max_materialized_bytes: usize,
}
struct Session {
    witness: Arc<Witness>,
    work: QueryWork,
    memory: SharedMemoryBudget,
    snapshot: u64,
    status: AtomicU8,
}
struct State {
    source: authority::ReviewDirectoryCursor,
    session: Arc<Retained<Session>>,
    _frame: MemoryReservation,
}
pub(in crate::engine) struct WitnessedReviewDirectoryCursor {
    state: Option<State>,
    finished: bool,
}
pub(in crate::engine) struct WitnessedReviewDirectoryPage {
    page: authority::ReviewDirectoryPage,
    session: Arc<Retained<Session>>,
    _frame: MemoryReservation,
}
impl std::fmt::Debug for WitnessedReviewDirectoryCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WitnessedReviewDirectoryCursor([REDACTED])")
    }
}
impl std::fmt::Debug for WitnessedReviewDirectoryPage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WitnessedReviewDirectoryPage([REDACTED])")
    }
}

struct Operation<'a> {
    session: &'a Session,
    armed: bool,
}
impl Session {
    fn begin(&self) -> Result<Operation<'_>> {
        if self
            .status
            .compare_exchange(OPEN, BUSY, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            self.status.store(FENCED, Ordering::Release);
            return Err(fenced());
        }
        Ok(Operation {
            session: self,
            armed: true,
        })
    }
    fn verify_in_scope(&self, db: &Database) -> Result<()> {
        if self.status.load(Ordering::Acquire) == FENCED {
            return Err(fenced());
        }
        self.work
            .shared()
            .with_budget(|work| work.check_deadline())
            .map_err(budget_error)?;
        self.witness.verify(db)
    }
    fn matches(&self, context: &SecurityQueryContext) -> bool {
        Arc::ptr_eq(&self.witness, &context.witness)
            && self.work.shares_account(&context.work)
            && self.memory.shares_account(&context.memory)
            && self.snapshot == context.snapshot
            && self.witness.maximum_payload_bytes == context.maximum_payload_bytes
    }
}
impl Operation<'_> {
    fn finish(mut self) -> Result<()> {
        self.session
            .status
            .compare_exchange(BUSY, OPEN, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| fenced())?;
        self.armed = false;
        Ok(())
    }
}
impl Drop for Operation<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.session.status.store(FENCED, Ordering::Release);
        }
    }
}
fn fenced() -> Error {
    Error::Conflict("review directory witness session is fenced".into())
}
fn cursor_frame_bytes() -> usize {
    size_of::<WitnessedReviewDirectoryCursor>() + 128
}
fn page_frame_bytes() -> usize {
    size_of::<WitnessedReviewDirectoryPage>() + 64
}

impl Database {
    pub(in crate::engine) fn open_review_directory_with_security_context(
        &self,
        context: &mut SecurityQueryContext,
        options: ReviewDirectoryOptions<'_>,
    ) -> Result<WitnessedReviewDirectoryCursor> {
        let witness = context.witness.clone();
        scoped(&witness.io, || {
            witness.verify(self)?;
            context
                .work
                .shared()
                .with_budget(|work| work.check_deadline())
                .map_err(budget_error)?;
            if context.snapshot != witness.authorization_head {
                return Err(Error::InvalidInput(
                    "review directory does not accept a historical context".into(),
                ));
            }
            if options.max_rows == 0
                || options.max_rows > 64
                || options.max_rows > self.config.storage.max_range_page_rows
                || options.max_scanned_ids == 0
                || options.max_scanned_ids > 4096
                || options.max_scanned_ids > self.config.storage.max_range_page_rows
                || options.max_materialized_bytes == 0
                || options.max_materialized_bytes
                    > self.config.storage.max_range_page_materialized_bytes
                || options.max_materialized_bytes > context.memory.usage().limit
            {
                return Err(Error::InvalidInput(
                    "review directory page bounds are invalid".into(),
                ));
            }
            let frame = context
                .memory
                .reserve(cursor_frame_bytes())
                .map_err(budget_error)?;
            let session = Arc::new(
                Retained::new(&context.memory, 0, || Session {
                    witness: witness.clone(),
                    work: context.work.clone(),
                    memory: context.memory.clone(),
                    snapshot: context.snapshot,
                    status: AtomicU8::new(OPEN),
                })
                .map_err(budget_error)?,
            );
            let operation = session.begin()?;
            let snapshot = authority::AuthorityRepository::capture_authority(
                &self.storage,
                witness.authorization_head,
                context.snapshot,
            )?;
            let source = snapshot.open_review_directory(&authority::ReviewDirectoryRequest {
                tenant: &witness.principal.tenant,
                status: options.status,
                first_created_at: options.first_created_at,
                last_created_at: options.last_created_at,
                after: options.after,
                max_rows: options.max_rows,
                max_scanned_ids: options.max_scanned_ids,
                max_materialized_bytes: options.max_materialized_bytes,
                max_row_payload_bytes: witness.maximum_payload_bytes,
                work: session.work.shared(),
                memory: &session.memory,
                observer: None,
            })?;
            #[cfg(test)]
            after_storage(self);
            session.verify_in_scope(self)?;
            operation.finish()?;
            Ok(WitnessedReviewDirectoryCursor {
                state: Some(State {
                    source,
                    session,
                    _frame: frame,
                }),
                finished: false,
            })
        })
    }
}
impl WitnessedReviewDirectoryCursor {
    pub(in crate::engine) fn next_page(
        &mut self,
        db: &Database,
    ) -> Result<Option<WitnessedReviewDirectoryPage>> {
        if self.finished {
            return Ok(None);
        }
        let mut state = self.state.take().ok_or_else(fenced)?;
        let session = state.session.clone();
        let operation = session.begin()?;
        let page = scoped(&session.witness.io, || {
            session.verify_in_scope(db)?;
            let frame = session
                .memory
                .reserve(page_frame_bytes())
                .map_err(budget_error)?;
            let page = state.source.next_page()?;
            #[cfg(test)]
            after_storage(db);
            session.verify_in_scope(db)?;
            Ok(page.map(|page| WitnessedReviewDirectoryPage {
                page,
                session: session.clone(),
                _frame: frame,
            }))
        })?;
        operation.finish()?;
        if page.is_none() {
            self.finished = true;
        } else {
            self.state = Some(state);
        }
        Ok(page)
    }
}
impl WitnessedReviewDirectoryPage {
    /// B may stage owned results here, publishing only after this returns Ok.
    /// The callback's public point reads install the same device scope themselves.
    pub(in crate::engine) fn with_context<T>(
        &self,
        db: &Database,
        context: &mut SecurityQueryContext,
        operation: impl FnOnce(&mut SecurityQueryContext, &authority::ReviewDirectoryPage) -> Result<T>,
    ) -> Result<T> {
        self.with_rows(db, |page| {
            if !self.session.matches(context) {
                return Err(Error::Forbidden);
            }
            operation(context, page)
        })
    }
    // Only the query_context implementation and its tests may consume metadata
    // without a live mutable context. The original witness/account remain owned.
    pub(super) fn with_rows<T>(
        &self,
        db: &Database,
        operation: impl FnOnce(&authority::ReviewDirectoryPage) -> Result<T>,
    ) -> Result<T> {
        let guard = self.session.begin()?;
        scoped(&self.session.witness.io, || {
            self.session.verify_in_scope(db)
        })?;
        let result = operation(&self.page);
        scoped(&self.session.witness.io, || {
            self.session.verify_in_scope(db)
        })?;
        let value = result?;
        guard.finish()?;
        Ok(value)
    }
}

#[cfg(test)]
type StorageHook = Box<dyn FnOnce(&Database)>;
#[cfg(test)]
thread_local! {static STORAGE_HOOK:std::cell::RefCell<Option<StorageHook>>=std::cell::RefCell::new(None);}
#[cfg(test)]
pub(super) fn set_storage_hook(hook: StorageHook) {
    STORAGE_HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
}
#[cfg(test)]
fn after_storage(db: &Database) {
    STORAGE_HOOK.with(|slot| {
        let hook = slot.borrow_mut().take();
        if let Some(hook) = hook {
            hook(db);
        }
    });
}
