//! One actual bounded decoder for both budget and already-admitted callers.
use super::*;

impl LocalAuthoritySnapshot {
    pub(super) fn read_admitted_observation(
        &self,
        tenant: &str,
        id: &str,
        maximum_payload_bytes: usize,
        work: &mut ResourceBudget,
        admit: &mut dyn FnMut(usize) -> Result<cognivium_common::MemoryReservation>,
        map_point_error: fn(cognivium_common::StableError) -> Error,
    ) -> Result<(Observation, cognivium_common::MemoryReservation)> {
        #[cfg(test)]
        OBSERVATION_POINT_CALLS.with(|calls| calls.set(calls.get() + 1));
        if self.requested != self.observed_head {
            return Err(Error::InvalidInput(
                "Observation detail requires a current authority snapshot".into(),
            ));
        }
        let requested_row = cognivium_storage_api::read_point_with_budget(
            self.objects.as_ref(),
            &object_key::<Observation>(tenant, id),
            maximum_payload_bytes,
            work,
        )
        .map_err(|error| {
            if matches!(
                error.code.as_str(),
                "BUDGET_EXCEEDED" | "DEADLINE_EXCEEDED" | "POINT_BUDGET_CONTRACT"
            ) {
                authority_read_error(error)
            } else {
                map_point_error(error)
            }
        })?
        .ok_or(Error::NotFound)?;
        let decoder_bytes = retrieval_decoder_bytes(requested_row.payload.len())?;
        let owner = admit(decoder_bytes)?;
        let row = requested_row;
        if owner.bytes() != decoder_bytes {
            return Err(corrupt_message(
                "admitted Observation decoder charge differs from its actual plan",
            ));
        }
        work.check_deadline().map_err(authority_read_error)?;
        let object = self.decode_requested::<Observation>(&row, tenant, id)?;
        work.check_deadline().map_err(authority_read_error)?;
        Ok((object, owner))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observation_admitted_point_binds_real_frame_and_rejects_underfunded_decoder_before_deserialization()
     {
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        let receipt = db
            .ingest(
                "tenant",
                "admitted-observation",
                crate::engine::tests::input(),
            )
            .unwrap();
        let observation = db
            .test_current_observation(&receipt.external_observation_id)
            .unwrap();
        let mutation = object_mutation(&observation).unwrap();
        assert_eq!(
            mutation.payload.len(),
            serde_json::to_vec(&observation).unwrap().len() + OBSERVATION_FRAME_BYTES
        );
        let snapshot = AuthorityRepository::capture_authority(&db.storage, 1, 1).unwrap();
        let memory = db.resource_governor.retained_memory().child(1024 * 1024);
        let mut work = ResourceBudget::new(
            1,
            mutation.payload.len() as u64,
            Deadline::after(std::time::Duration::from_secs(30)),
        );
        let before = observation_decode_calls();
        let result = snapshot.observation_admitted(
            "tenant",
            &receipt.external_observation_id,
            mutation.payload.len(),
            &mut work,
            &mut |_| memory.reserve(1).map_err(storage_error),
        );
        assert!(matches!(result, Err(Error::Corruption { .. })));
        assert_eq!(observation_decode_calls(), before);
        assert_eq!(memory.usage().used, 0);
    }
}
