use super::object::ObjectAccess;
use super::*;

pub struct AuthorizedResource {
    pub(super) object: ResourceObject,
    pub(super) witness: Arc<Witness>,
    _owner: MemoryReservation,
}
impl std::fmt::Debug for AuthorizedResource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorizedResource").finish_non_exhaustive()
    }
}
impl AuthorizedResource {
    pub fn value<'a>(&'a self, db: &Database) -> Result<&'a ResourceObject> {
        scoped(&self.witness.io, || self.witness.verify(db))?;
        Ok(&self.object)
    }
}
impl Database {
    pub fn resource_with_security_context(
        &self,
        context: &mut SecurityQueryContext,
        target: &ObjectLabelTarget,
    ) -> Result<AuthorizedResource> {
        context.work.consume_candidates(1).map_err(budget_error)?;
        if !matches!(
            target.kind,
            ObjectKind::Resource | ObjectKind::Entity | ObjectKind::Artifact | ObjectKind::Chunk
        ) {
            return Err(Error::Forbidden);
        }
        let witness = context.witness.clone();
        scoped(&witness.io, || {
            witness.verify(self)?;
            if witness
                .principal
                .grant
                .targets
                .as_ref()
                .is_some_and(|targets| targets.binary_search(target).is_err())
            {
                return Err(Error::Forbidden);
            }
            if context.remaining_rows == 0 {
                return Err(Error::Backpressure {
                    code: "SECURITY_QUERY_ROWS".into(),
                    message: "query row allowance exhausted".into(),
                });
            }
            // Labels come from the context's current security head, never the
            // potentially historical business snapshot.
            if !context.decide_target(self, target, ObjectAccess::EntireObject)? {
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
                authority.resource_bounded(
                    &witness.principal.tenant,
                    &target.id,
                    context.maximum_payload_bytes,
                    work,
                    &context.memory,
                )
            })?;
            // Package before any fallible check. Field drop order frees the
            // object before returning its budget, including errors and unwind.
            let result = AuthorizedResource {
                object,
                witness: witness.clone(),
                _owner: owner,
            };
            let actual_kind = match &result.object.payload {
                ResourcePayload::Resource { .. } => ObjectKind::Resource,
                ResourcePayload::Entity { .. } => ObjectKind::Entity,
                ResourcePayload::Artifact { .. } => ObjectKind::Artifact,
                ResourcePayload::Chunk { .. } => ObjectKind::Chunk,
            };
            if actual_kind != target.kind {
                return Err(Error::Forbidden);
            }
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
thread_local! { static PUBLISH_HOOK:std::cell::RefCell<Option<PublishHook>>=std::cell::RefCell::new(None); }
#[cfg(test)]
pub(super) fn set_publish_hook(hook: PublishHook) {
    PUBLISH_HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
}
#[cfg(test)]
fn publish_hook(db: &Database) {
    let callback = PUBLISH_HOOK.with(|slot| slot.borrow_mut().take());
    if let Some(callback) = callback {
        callback(db);
    }
}
