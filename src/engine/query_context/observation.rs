//! A current Observation is read only after its whole-object authorization.
use super::object::ObjectAccess;
use super::*;

pub struct AuthorizedObservation {
    pub(super) object: Observation,
    pub(super) witness: Arc<Witness>,
    _owner: MemoryReservation,
}

impl std::fmt::Debug for AuthorizedObservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorizedObservation")
            .finish_non_exhaustive()
    }
}

impl AuthorizedObservation {
    pub fn value<'a>(&'a self, db: &Database) -> Result<&'a Observation> {
        scoped(&self.witness.io, || self.witness.verify(db))?;
        Ok(&self.object)
    }
}

impl Database {
    pub fn observation_with_security_context(
        &self,
        context: &mut SecurityQueryContext,
        id: &str,
    ) -> Result<AuthorizedObservation> {
        if id.is_empty() || id.len() > 256 || id.trim() != id || id.chars().any(char::is_control) {
            return Err(Error::InvalidInput("Observation id is invalid".into()));
        }
        context.work.consume_candidates(1).map_err(budget_error)?;
        let target = ObjectLabelTarget {
            kind: ObjectKind::Observation,
            id: id.to_owned(),
        };
        let witness = context.witness.clone();
        scoped(&witness.io, || {
            witness.verify(self)?;
            if context.snapshot != witness.authorization_head {
                return Err(Error::InvalidInput(
                    "Observation detail does not support historical snapshots".into(),
                ));
            }
            if witness
                .principal
                .grant
                .targets
                .as_ref()
                .is_some_and(|allowed| allowed.binary_search(&target).is_err())
            {
                return Err(Error::Forbidden);
            }
            if context.remaining_rows == 0 {
                return Err(Error::Backpressure {
                    code: "SECURITY_QUERY_ROWS".into(),
                    message: "query row allowance exhausted".into(),
                });
            }
            if !context.decide_target(self, &target, ObjectAccess::EntireObject)? {
                return Err(Error::Forbidden);
            }
            let _input = context
                .memory
                .reserve(context.maximum_payload_bytes.saturating_add(4096))
                .map_err(budget_error)?;
            let authority = authority::AuthorityRepository::capture_authority(
                &self.storage,
                witness.authorization_head,
                context.snapshot,
            )?;
            let (object, owner) = context.work.with(|work| {
                authority.observation_bounded(
                    &witness.principal.tenant,
                    id,
                    context.maximum_payload_bytes,
                    work,
                    &context.memory,
                )
            })?;
            let result = AuthorizedObservation {
                object,
                witness: witness.clone(),
                _owner: owner,
            };
            #[cfg(test)]
            publish_hook(self);
            witness.verify(self)?;
            context.remaining_rows -= 1;
            Ok(result)
        })
    }
}

#[cfg(test)]
type PublishHook = Box<dyn FnOnce(&Database)>;
#[cfg(test)]
thread_local! {static PUBLISH_HOOK:std::cell::RefCell<Option<PublishHook>>=std::cell::RefCell::new(None);}
#[cfg(test)]
pub(super) fn set_publish_hook(hook: PublishHook) {
    PUBLISH_HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
}
#[cfg(test)]
fn publish_hook(db: &Database) {
    if let Some(hook) = PUBLISH_HOOK.with(|slot| slot.borrow_mut().take()) {
        hook(db);
    }
}
