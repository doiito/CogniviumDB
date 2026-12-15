use super::*;

type ProjectionGenerationKey = (String, String, u64);

#[derive(Debug)]
pub(in crate::engine) struct ContextCatalogAdmission {
    plan: context_registration_memory::ContextCatalogPlan,
    record_owner: cognivium_common::MemoryReservation,
    active_owner: cognivium_common::MemoryReservation,
}

#[derive(Debug)]
pub(in crate::engine) struct ShapeSetCatalogAdmission {
    plan: shape_set_registration_memory::ShapeSetCatalogPlan,
    owner: cognivium_common::MemoryReservation,
    compiled: shape_set_registration_memory::ShapeSetCompiledAdmission,
}

#[derive(Debug)]
pub(in crate::engine) struct OntologyCatalogAdmission {
    plan: ontology_registration_memory::OntologyCatalogPlan,
    owner: cognivium_common::MemoryReservation,
    compiled: ontology_registration_memory::OntologyCompiledAdmission,
}

#[derive(Debug)]
pub(in crate::engine) struct ProjectionSetCatalogAdmission {
    plan: projection_set_registration_memory::ProjectionSetCatalogPlan,
    owner: cognivium_common::MemoryReservation,
    compiled: projection_set_registration_memory::ProjectionSetCompiledAdmission,
}

#[derive(Debug)]
pub(in crate::engine) struct ShapeSetActiveCatalogAdmission {
    plan: shape_set_activation_memory::ShapeSetActiveCatalogPlan,
    owner: Option<cognivium_common::MemoryReservation>,
}

#[derive(Debug)]
pub(in crate::engine) struct OntologyActiveCatalogAdmission {
    plan: ontology_activation_memory::OntologyActiveCatalogPlan,
    owner: Option<cognivium_common::MemoryReservation>,
}

#[derive(Debug)]
pub(in crate::engine) struct ProjectionSetActiveCatalogAdmission {
    plan: projection_set_activation_memory::ProjectionSetActiveCatalogPlan,
    owner: Option<cognivium_common::MemoryReservation>,
}

#[derive(Debug)]
pub(in crate::engine) struct ProjectionRowsAdmission {
    key: ProjectionGenerationKey,
    owner: cognivium_common::MemoryReservation,
}

#[derive(Debug)]
pub(in crate::engine) struct ProjectionRowsDeltaAdmission {
    key: ProjectionGenerationKey,
    commit_seq: u64,
    owner: cognivium_common::MemoryReservation,
}

#[derive(Debug)]
pub(in crate::engine) struct SemanticDocumentStateAdmission {
    plan: semantic_state_memory::SemanticDocumentStatePlan,
    history_owner: cognivium_common::MemoryReservation,
    current_owner: cognivium_common::MemoryReservation,
}

impl ProjectionRowsAdmission {
    pub(in crate::engine) fn validate(
        &self,
        tenant: &str,
        projection_set_id: &str,
        generation: u64,
        expected_bytes: usize,
    ) -> Result<()> {
        if self.key != (tenant.to_owned(), projection_set_id.to_owned(), generation)
            || self.owner.bytes() != expected_bytes
        {
            return Err(corrupt_message(
                "ProjectionSet State memory admission does not match durable rows",
            ));
        }
        Ok(())
    }
}

impl ProjectionRowsDeltaAdmission {
    pub(in crate::engine) fn validate(
        &self,
        tenant: &str,
        document: &SemanticDocumentRecord,
        rows: &[TypedProjectionRecord],
        commit_seq: u64,
    ) -> Result<()> {
        let key = projection_rows_delta_key(tenant, document, rows, commit_seq)?;
        let expected_bytes = typed_projection_rows_retained_bytes(rows)?;
        if self.key != key || self.commit_seq != commit_seq || self.owner.bytes() != expected_bytes
        {
            return Err(corrupt_message(
                "ProjectionSet State delta admission does not match durable rows",
            ));
        }
        Ok(())
    }
}

impl SemanticDocumentStateAdmission {
    pub(in crate::engine) fn validate(
        &self,
        tenant: &str,
        document: &SemanticDocumentRecord,
        derived: &[DerivedSemanticRecord],
        commit_seq: u64,
    ) -> Result<()> {
        let expected = semantic_state_memory::plan(tenant, document, derived, commit_seq)?;
        if self.plan != expected
            || self.history_owner.bytes() != expected.history_bytes
            || self.current_owner.bytes() != expected.current_bytes
        {
            return Err(corrupt_message(
                "semantic document State admission does not match durable content",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct ContextRecordOwner {
    memory: cognivium_common::MemoryReservation,
    referenced: bool,
}

#[derive(Debug, Default)]
pub(crate) struct SemanticState {
    pub contexts: BTreeMap<(String, String), ContextRecord>,
    pub active_contexts: HashMap<(String, String), String>,
    pub shape_sets: BTreeMap<(String, String, u64), ShapeSetRecord>,
    pub active_shape_sets: BTreeMap<(String, String), u64>,
    pub compiled_shapes: BTreeMap<(String, String, u64), CompiledShapeSet>,
    pub ontologies: BTreeMap<(String, String, u64), OntologyRecord>,
    pub active_ontologies: BTreeMap<(String, String), u64>,
    pub compiled_ontologies: BTreeMap<(String, String, u64), CompiledOntology>,
    pub projection_sets: BTreeMap<(String, String, u64), ProjectionSetRecord>,
    pub active_projection_sets: BTreeMap<(String, String), u64>,
    pub compiled_projection_sets: BTreeMap<(String, String, u64), CompiledProjectionSet>,
    pub semantic_documents: HashMap<String, SemanticDocumentRecord>,
    pub semantic_document_versions: Vec<SemanticDocumentRecord>,
    pub derived_semantics: Vec<DerivedSemanticRecord>,
    pub projection_rows: Vec<TypedProjectionRecord>,
    context_record_memory: HashMap<(String, String), ContextRecordOwner>,
    historical_contexts: BTreeMap<u64, (ContextRecord, cognivium_common::MemoryReservation)>,
    active_context_memory: HashMap<(String, String), cognivium_common::MemoryReservation>,
    shape_set_memory: BTreeMap<ProjectionGenerationKey, cognivium_common::MemoryReservation>,
    active_shape_set_memory: BTreeMap<(String, String), cognivium_common::MemoryReservation>,
    ontology_memory: BTreeMap<ProjectionGenerationKey, cognivium_common::MemoryReservation>,
    active_ontology_memory: BTreeMap<(String, String), cognivium_common::MemoryReservation>,
    projection_set_memory: BTreeMap<ProjectionGenerationKey, cognivium_common::MemoryReservation>,
    active_projection_set_memory: BTreeMap<(String, String), cognivium_common::MemoryReservation>,
    projection_row_memory:
        BTreeMap<ProjectionGenerationKey, Vec<cognivium_common::MemoryReservation>>,
    semantic_document_history_memory: Vec<cognivium_common::MemoryReservation>,
    semantic_document_current_memory: HashMap<String, cognivium_common::MemoryReservation>,
    schema_catalog_revision: u64,
    catalog_memory: Option<cognivium_common::SharedMemoryBudget>,
}

impl SemanticState {
    pub(in crate::engine) const fn schema_catalog_revision(&self) -> u64 {
        self.schema_catalog_revision
    }

    pub(in crate::engine) fn advance_schema_catalog_revision(
        &mut self,
        commit_seq: u64,
    ) -> Result<()> {
        if commit_seq == 0 || commit_seq <= self.schema_catalog_revision() {
            return Err(corrupt_message(
                "schema catalog revision is not strictly monotonic",
            ));
        }
        self.schema_catalog_revision = commit_seq;
        Ok(())
    }

    pub(in crate::engine) fn with_catalog_memory(
        memory: &cognivium_common::SharedMemoryBudget,
    ) -> Self {
        Self {
            catalog_memory: Some(memory.clone()),
            ..Self::default()
        }
    }

    pub(in crate::engine) fn catalog_memory(
        &self,
    ) -> Result<&cognivium_common::SharedMemoryBudget> {
        self.catalog_memory
            .as_ref()
            .ok_or_else(|| corrupt_message("semantic State is missing its retained-memory parent"))
    }

    pub(in crate::engine) fn prepare_context_catalog_admission(
        &self,
        tenant: &str,
        context: &ContextRecord,
        commit_seq: u64,
    ) -> Result<ContextCatalogAdmission> {
        let (record_bytes, active_bytes) =
            context_registration_memory::catalog_memory_bytes(tenant, context)?;
        let total_bytes = record_bytes
            .checked_add(active_bytes)
            .ok_or_else(|| Error::InvalidInput("Context catalog memory overflows".into()))?;
        let mut record_owner = self
            .catalog_memory()?
            .reserve(total_bytes)
            .map_err(|error| Error::Backpressure {
                code: "SEMANTIC_CATALOG_MEMORY".into(),
                message: format!(
                    "Context catalog retained memory is exhausted: {}",
                    error.message
                ),
            })?;
        let active_owner = record_owner
            .split_off(active_bytes)
            .map_err(storage_error)?;
        let plan = context_registration_memory::catalog_plan(tenant, context, commit_seq)?;
        Ok(ContextCatalogAdmission {
            plan,
            record_owner,
            active_owner,
        })
    }

    pub(in crate::engine) fn prepare_shape_set_catalog_admission(
        &self,
        record: &ManagementRecord,
        compiled: shape_set_registration_memory::ShapeSetCompiledAdmission,
    ) -> Result<ShapeSetCatalogAdmission> {
        let ManagementOperation::RegisterShapeSet { shape_set } = &record.operation else {
            return Err(corrupt_message(
                "ShapeSet catalog admission requires a registration record",
            ));
        };
        compiled.validate(record)?;
        let bytes = shape_set_registration_memory::catalog_memory_bytes(
            &record.tenant_id,
            shape_set,
            compiled.compiled(),
        )?;
        let owner = self
            .catalog_memory()?
            .reserve(bytes)
            .map_err(|error| Error::Backpressure {
                code: "SEMANTIC_CATALOG_MEMORY".into(),
                message: format!(
                    "ShapeSet catalog retained memory is exhausted: {}",
                    error.message
                ),
            })?;
        let plan = shape_set_registration_memory::catalog_plan(
            &record.tenant_id,
            shape_set,
            compiled.compiled(),
            record.commit_seq,
        )?;
        if plan.bytes != bytes {
            return Err(corrupt_message(
                "ShapeSet catalog size changed while preparing admission",
            ));
        }
        Ok(ShapeSetCatalogAdmission {
            plan,
            owner,
            compiled,
        })
    }

    pub(in crate::engine) fn validate_shape_set_catalog_admission(
        &self,
        admission: &ShapeSetCatalogAdmission,
        record: &ManagementRecord,
    ) -> Result<()> {
        let ManagementOperation::RegisterShapeSet { shape_set } = &record.operation else {
            return Err(corrupt_message(
                "ShapeSet catalog admission requires a registration record",
            ));
        };
        admission.compiled.validate(record)?;
        shape_set_registration_memory::validate_catalog_plan(
            &admission.plan,
            &record.tenant_id,
            shape_set,
            admission.compiled.compiled(),
            record.commit_seq,
        )?;
        if admission.owner.bytes() != admission.plan.bytes {
            return Err(corrupt_message(
                "ShapeSet catalog owner does not match its memory plan",
            ));
        }
        Ok(())
    }

    pub(in crate::engine) fn consume_shape_set_catalog_admission(
        &self,
        admission: ShapeSetCatalogAdmission,
        record: &ManagementRecord,
    ) -> Result<(
        ProjectionGenerationKey,
        cognivium_semantic::CompiledShapeSet,
        cognivium_common::MemoryReservation,
    )> {
        self.validate_shape_set_catalog_admission(&admission, record)?;
        let ShapeSetCatalogAdmission {
            plan,
            owner,
            compiled,
        } = admission;
        Ok((plan.key, compiled.into_compiled(), owner))
    }

    pub(in crate::engine) fn install_shape_set_catalog_owner(
        &mut self,
        key: ProjectionGenerationKey,
        owner: cognivium_common::MemoryReservation,
    ) {
        self.shape_set_memory.insert(key, owner);
    }

    pub(in crate::engine) fn prepare_ontology_catalog_admission(
        &self,
        record: &ManagementRecord,
        compiled: ontology_registration_memory::OntologyCompiledAdmission,
    ) -> Result<OntologyCatalogAdmission> {
        let ManagementOperation::RegisterOntology { ontology } = &record.operation else {
            return Err(corrupt_message(
                "Ontology catalog admission requires a registration record",
            ));
        };
        compiled.validate(record)?;
        let bytes = ontology_registration_memory::catalog_memory_bytes(
            &record.tenant_id,
            ontology,
            compiled.compiled(),
        )?;
        let owner = self
            .catalog_memory()?
            .reserve(bytes)
            .map_err(|error| Error::Backpressure {
                code: "SEMANTIC_CATALOG_MEMORY".into(),
                message: format!(
                    "Ontology catalog retained memory is exhausted: {}",
                    error.message
                ),
            })?;
        let plan = ontology_registration_memory::catalog_plan(
            &record.tenant_id,
            ontology,
            compiled.compiled(),
            record.commit_seq,
        )?;
        if plan.bytes != bytes {
            return Err(corrupt_message(
                "Ontology catalog size changed while preparing admission",
            ));
        }
        Ok(OntologyCatalogAdmission {
            plan,
            owner,
            compiled,
        })
    }

    pub(in crate::engine) fn validate_ontology_catalog_admission(
        &self,
        admission: &OntologyCatalogAdmission,
        record: &ManagementRecord,
    ) -> Result<()> {
        let ManagementOperation::RegisterOntology { ontology } = &record.operation else {
            return Err(corrupt_message(
                "Ontology catalog admission requires a registration record",
            ));
        };
        admission.compiled.validate(record)?;
        ontology_registration_memory::validate_catalog_plan(
            &admission.plan,
            &record.tenant_id,
            ontology,
            admission.compiled.compiled(),
            record.commit_seq,
        )?;
        if admission.owner.bytes() != admission.plan.bytes {
            return Err(corrupt_message(
                "Ontology catalog owner does not match its memory plan",
            ));
        }
        Ok(())
    }

    pub(in crate::engine) fn consume_ontology_catalog_admission(
        &self,
        admission: OntologyCatalogAdmission,
        record: &ManagementRecord,
    ) -> Result<(
        ProjectionGenerationKey,
        cognivium_semantic::CompiledOntology,
        cognivium_common::MemoryReservation,
    )> {
        self.validate_ontology_catalog_admission(&admission, record)?;
        let OntologyCatalogAdmission {
            plan,
            owner,
            compiled,
        } = admission;
        Ok((plan.key, compiled.into_compiled(), owner))
    }

    pub(in crate::engine) fn install_ontology_catalog_owner(
        &mut self,
        key: ProjectionGenerationKey,
        owner: cognivium_common::MemoryReservation,
    ) {
        self.ontology_memory.insert(key, owner);
    }

    pub(in crate::engine) fn prepare_projection_set_catalog_admission(
        &self,
        record: &ManagementRecord,
        compiled: projection_set_registration_memory::ProjectionSetCompiledAdmission,
    ) -> Result<ProjectionSetCatalogAdmission> {
        let ManagementOperation::RegisterProjectionSet { projection_set } = &record.operation
        else {
            return Err(corrupt_message(
                "ProjectionSet catalog admission requires a registration record",
            ));
        };
        compiled.validate(record)?;
        let bytes = projection_set_registration_memory::catalog_memory_bytes(
            &record.tenant_id,
            projection_set,
            compiled.compiled(),
        )?;
        let owner = self
            .catalog_memory()?
            .reserve(bytes)
            .map_err(|error| Error::Backpressure {
                code: "SEMANTIC_CATALOG_MEMORY".into(),
                message: format!(
                    "ProjectionSet catalog retained memory is exhausted: {}",
                    error.message
                ),
            })?;
        let plan = projection_set_registration_memory::catalog_plan(
            &record.tenant_id,
            projection_set,
            compiled.compiled(),
            record.commit_seq,
        )?;
        if plan.bytes != bytes {
            return Err(corrupt_message(
                "ProjectionSet catalog size changed while preparing admission",
            ));
        }
        Ok(ProjectionSetCatalogAdmission {
            plan,
            owner,
            compiled,
        })
    }

    pub(in crate::engine) fn validate_projection_set_catalog_admission(
        &self,
        admission: &ProjectionSetCatalogAdmission,
        record: &ManagementRecord,
    ) -> Result<()> {
        let ManagementOperation::RegisterProjectionSet { projection_set } = &record.operation
        else {
            return Err(corrupt_message(
                "ProjectionSet catalog admission requires a registration record",
            ));
        };
        admission.compiled.validate(record)?;
        projection_set_registration_memory::validate_catalog_plan(
            &admission.plan,
            &record.tenant_id,
            projection_set,
            admission.compiled.compiled(),
            record.commit_seq,
        )?;
        if admission.owner.bytes() != admission.plan.bytes {
            return Err(corrupt_message(
                "ProjectionSet catalog owner does not match its memory plan",
            ));
        }
        Ok(())
    }

    pub(in crate::engine) fn consume_projection_set_catalog_admission(
        &self,
        admission: ProjectionSetCatalogAdmission,
        record: &ManagementRecord,
    ) -> Result<(
        ProjectionGenerationKey,
        cognivium_semantic::CompiledProjectionSet,
        cognivium_common::MemoryReservation,
    )> {
        self.validate_projection_set_catalog_admission(&admission, record)?;
        let ProjectionSetCatalogAdmission {
            plan,
            owner,
            compiled,
        } = admission;
        Ok((plan.key, compiled.into_compiled(), owner))
    }

    pub(in crate::engine) fn install_projection_set_catalog_owner(
        &mut self,
        key: ProjectionGenerationKey,
        owner: cognivium_common::MemoryReservation,
    ) {
        self.projection_set_memory.insert(key, owner);
    }

    pub(in crate::engine) fn validate_projection_set_catalog_owner(
        &self,
        key: &ProjectionGenerationKey,
    ) -> Result<()> {
        let record = self
            .projection_sets
            .get(key)
            .ok_or_else(|| corrupt_message("ProjectionSet catalog record is missing"))?;
        let compiled = self
            .compiled_projection_sets
            .get(key)
            .ok_or_else(|| corrupt_message("ProjectionSet compiled catalog is missing"))?;
        let expected =
            projection_set_registration_memory::catalog_memory_bytes(&key.0, record, compiled)?;
        if self
            .projection_set_memory
            .get(key)
            .is_none_or(|owner| owner.bytes() != expected)
        {
            return Err(corrupt_message(
                "ProjectionSet catalog owner has an invalid charge",
            ));
        }
        Ok(())
    }

    pub(in crate::engine) fn prepare_shape_set_active_catalog_admission(
        &self,
        record: &ManagementRecord,
    ) -> Result<ShapeSetActiveCatalogAdmission> {
        let ManagementOperation::ActivateShapeSet { shape_set_id, .. } = &record.operation else {
            return Err(corrupt_message(
                "ShapeSet active catalog admission requires an activation record",
            ));
        };
        let active = self
            .active_shape_sets
            .iter()
            .find(|((owner, id), _)| owner == &record.tenant_id && id == shape_set_id);
        let existing_owner = self
            .active_shape_set_memory
            .iter()
            .find(|((owner, id), _)| owner == &record.tenant_id && id == shape_set_id)
            .map(|(_, owner)| owner);
        let bytes = shape_set_activation_memory::active_catalog_memory_bytes(
            &record.tenant_id,
            shape_set_id,
        )?;
        let owner = match (active, existing_owner) {
            (None, None) => Some(self.catalog_memory()?.reserve(bytes).map_err(|error| {
                Error::Backpressure {
                    code: "SEMANTIC_CATALOG_MEMORY".into(),
                    message: format!(
                        "ShapeSet active catalog retained memory is exhausted: {}",
                        error.message
                    ),
                }
            })?),
            (Some(_), Some(owner)) if owner.bytes() == bytes => None,
            (Some(_), Some(_)) => {
                return Err(corrupt_message(
                    "ShapeSet active catalog owner has an invalid charge",
                ));
            }
            _ => {
                return Err(corrupt_message(
                    "ShapeSet active catalog and owner maps are inconsistent",
                ));
            }
        };
        let plan = shape_set_activation_memory::active_catalog_plan(record)?;
        Ok(ShapeSetActiveCatalogAdmission { plan, owner })
    }

    pub(in crate::engine) fn validate_shape_set_active_catalog_admission(
        &self,
        admission: &ShapeSetActiveCatalogAdmission,
        record: &ManagementRecord,
    ) -> Result<()> {
        shape_set_activation_memory::validate_active_catalog_plan(&admission.plan, record)?;
        let active_exists = self.active_shape_sets.contains_key(&admission.plan.key);
        let existing_owner = self.active_shape_set_memory.get(&admission.plan.key);
        match (&admission.owner, active_exists, existing_owner) {
            (Some(owner), false, None) if owner.bytes() == admission.plan.bytes => Ok(()),
            (None, true, Some(owner)) if owner.bytes() == admission.plan.bytes => Ok(()),
            _ => Err(corrupt_message(
                "ShapeSet active catalog admission does not match current State ownership",
            )),
        }
    }

    pub(in crate::engine) fn consume_shape_set_active_catalog_admission(
        &self,
        admission: ShapeSetActiveCatalogAdmission,
        record: &ManagementRecord,
    ) -> Result<(
        (String, String),
        Option<cognivium_common::MemoryReservation>,
    )> {
        self.validate_shape_set_active_catalog_admission(&admission, record)?;
        Ok((admission.plan.key, admission.owner))
    }

    pub(in crate::engine) fn install_shape_set_active_catalog_owner(
        &mut self,
        key: (String, String),
        owner: Option<cognivium_common::MemoryReservation>,
    ) -> Result<()> {
        if !self.active_shape_sets.contains_key(&key) {
            return Err(corrupt_message(
                "ShapeSet active catalog admission target is missing",
            ));
        }
        match owner {
            Some(owner) => {
                if self.active_shape_set_memory.contains_key(&key) {
                    return Err(corrupt_message(
                        "ShapeSet active catalog owner was installed twice",
                    ));
                }
                self.active_shape_set_memory.insert(key, owner);
            }
            None if !self.active_shape_set_memory.contains_key(&key) => {
                return Err(corrupt_message(
                    "ShapeSet active catalog owner is missing during reuse",
                ));
            }
            None => {}
        }
        Ok(())
    }

    pub(in crate::engine) fn prepare_ontology_active_catalog_admission(
        &self,
        record: &ManagementRecord,
    ) -> Result<OntologyActiveCatalogAdmission> {
        let ManagementOperation::ActivateOntology { ontology_id, .. } = &record.operation else {
            return Err(corrupt_message(
                "Ontology active catalog admission requires an activation record",
            ));
        };
        let active = self
            .active_ontologies
            .iter()
            .find(|((owner, id), _)| owner == &record.tenant_id && id == ontology_id);
        let existing_owner = self
            .active_ontology_memory
            .iter()
            .find(|((owner, id), _)| owner == &record.tenant_id && id == ontology_id)
            .map(|(_, owner)| owner);
        let bytes = ontology_activation_memory::active_catalog_memory_bytes(
            &record.tenant_id,
            ontology_id,
        )?;
        let owner = match (active, existing_owner) {
            (None, None) => Some(self.catalog_memory()?.reserve(bytes).map_err(|error| {
                Error::Backpressure {
                    code: "SEMANTIC_CATALOG_MEMORY".into(),
                    message: format!(
                        "Ontology active catalog retained memory is exhausted: {}",
                        error.message
                    ),
                }
            })?),
            (Some(_), Some(owner)) if owner.bytes() == bytes => None,
            (Some(_), Some(_)) => {
                return Err(corrupt_message(
                    "Ontology active catalog owner has an invalid charge",
                ));
            }
            _ => {
                return Err(corrupt_message(
                    "Ontology active catalog and owner maps are inconsistent",
                ));
            }
        };
        let plan = ontology_activation_memory::active_catalog_plan(record)?;
        Ok(OntologyActiveCatalogAdmission { plan, owner })
    }

    pub(in crate::engine) fn validate_ontology_active_catalog_admission(
        &self,
        admission: &OntologyActiveCatalogAdmission,
        record: &ManagementRecord,
    ) -> Result<()> {
        ontology_activation_memory::validate_active_catalog_plan(&admission.plan, record)?;
        let active_exists = self.active_ontologies.contains_key(&admission.plan.key);
        let existing_owner = self.active_ontology_memory.get(&admission.plan.key);
        match (&admission.owner, active_exists, existing_owner) {
            (Some(owner), false, None) if owner.bytes() == admission.plan.bytes => Ok(()),
            (None, true, Some(owner)) if owner.bytes() == admission.plan.bytes => Ok(()),
            _ => Err(corrupt_message(
                "Ontology active catalog admission does not match current State ownership",
            )),
        }
    }

    pub(in crate::engine) fn consume_ontology_active_catalog_admission(
        &self,
        admission: OntologyActiveCatalogAdmission,
        record: &ManagementRecord,
    ) -> Result<(
        (String, String),
        Option<cognivium_common::MemoryReservation>,
    )> {
        self.validate_ontology_active_catalog_admission(&admission, record)?;
        Ok((admission.plan.key, admission.owner))
    }

    pub(in crate::engine) fn install_ontology_active_catalog_owner(
        &mut self,
        key: (String, String),
        owner: Option<cognivium_common::MemoryReservation>,
    ) -> Result<()> {
        if !self.active_ontologies.contains_key(&key) {
            return Err(corrupt_message(
                "Ontology active catalog admission target is missing",
            ));
        }
        match owner {
            Some(owner) => {
                if self.active_ontology_memory.contains_key(&key) {
                    return Err(corrupt_message(
                        "Ontology active catalog owner was installed twice",
                    ));
                }
                self.active_ontology_memory.insert(key, owner);
            }
            None if !self.active_ontology_memory.contains_key(&key) => {
                return Err(corrupt_message(
                    "Ontology active catalog owner is missing during reuse",
                ));
            }
            None => {}
        }
        Ok(())
    }

    pub(in crate::engine) fn prepare_projection_set_active_catalog_admission(
        &self,
        record: &ManagementRecord,
    ) -> Result<ProjectionSetActiveCatalogAdmission> {
        let ManagementOperation::ActivateProjectionSet {
            projection_set_id, ..
        } = &record.operation
        else {
            return Err(corrupt_message(
                "ProjectionSet active catalog admission requires an activation record",
            ));
        };
        let active = self
            .active_projection_sets
            .iter()
            .find(|((owner, id), _)| owner == &record.tenant_id && id == projection_set_id);
        let existing_owner = self
            .active_projection_set_memory
            .iter()
            .find(|((owner, id), _)| owner == &record.tenant_id && id == projection_set_id)
            .map(|(_, owner)| owner);
        let bytes = projection_set_activation_memory::active_catalog_memory_bytes(
            &record.tenant_id,
            projection_set_id,
        )?;
        let owner = match (active, existing_owner) {
            (None, None) => Some(self.catalog_memory()?.reserve(bytes).map_err(|error| {
                Error::Backpressure {
                    code: "SEMANTIC_CATALOG_MEMORY".into(),
                    message: format!(
                        "ProjectionSet active catalog retained memory is exhausted: {}",
                        error.message
                    ),
                }
            })?),
            (Some(_), Some(owner)) if owner.bytes() == bytes => None,
            (Some(_), Some(_)) => {
                return Err(corrupt_message(
                    "ProjectionSet active catalog owner has an invalid charge",
                ));
            }
            _ => {
                return Err(corrupt_message(
                    "ProjectionSet active catalog and owner maps are inconsistent",
                ));
            }
        };
        let plan = projection_set_activation_memory::active_catalog_plan(record)?;
        Ok(ProjectionSetActiveCatalogAdmission { plan, owner })
    }

    pub(in crate::engine) fn validate_projection_set_active_catalog_admission(
        &self,
        admission: &ProjectionSetActiveCatalogAdmission,
        record: &ManagementRecord,
    ) -> Result<()> {
        projection_set_activation_memory::validate_active_catalog_plan(&admission.plan, record)?;
        let active_exists = self
            .active_projection_sets
            .contains_key(&admission.plan.key);
        let existing_owner = self.active_projection_set_memory.get(&admission.plan.key);
        match (&admission.owner, active_exists, existing_owner) {
            (Some(owner), false, None) if owner.bytes() == admission.plan.bytes => Ok(()),
            (None, true, Some(owner)) if owner.bytes() == admission.plan.bytes => Ok(()),
            _ => Err(corrupt_message(
                "ProjectionSet active catalog admission does not match current State ownership",
            )),
        }
    }

    pub(in crate::engine) fn consume_projection_set_active_catalog_admission(
        &self,
        admission: ProjectionSetActiveCatalogAdmission,
        record: &ManagementRecord,
    ) -> Result<(
        (String, String),
        Option<cognivium_common::MemoryReservation>,
    )> {
        self.validate_projection_set_active_catalog_admission(&admission, record)?;
        Ok((admission.plan.key, admission.owner))
    }

    pub(in crate::engine) fn install_projection_set_active_catalog_owner(
        &mut self,
        key: (String, String),
        owner: Option<cognivium_common::MemoryReservation>,
    ) -> Result<()> {
        if !self.active_projection_sets.contains_key(&key) {
            return Err(corrupt_message(
                "ProjectionSet active catalog admission target is missing",
            ));
        }
        match owner {
            Some(owner) => {
                if self.active_projection_set_memory.contains_key(&key) {
                    return Err(corrupt_message(
                        "ProjectionSet active catalog owner was installed twice",
                    ));
                }
                self.active_projection_set_memory.insert(key, owner);
            }
            None if !self.active_projection_set_memory.contains_key(&key) => {
                return Err(corrupt_message(
                    "ProjectionSet active catalog owner is missing during reuse",
                ));
            }
            None => {}
        }
        Ok(())
    }

    pub(in crate::engine) fn validate_context_catalog_admission(
        &self,
        admission: &ContextCatalogAdmission,
        tenant: &str,
        context: &ContextRecord,
        commit_seq: u64,
    ) -> Result<()> {
        context_registration_memory::validate_catalog_plan(
            &admission.plan,
            tenant,
            context,
            commit_seq,
        )?;
        if admission.record_owner.bytes() != admission.plan.record_bytes
            || admission.active_owner.bytes() != admission.plan.active_bytes
        {
            return Err(corrupt_message(
                "Context catalog owners do not match their memory plan",
            ));
        }
        Ok(())
    }

    pub(in crate::engine) fn pin_context_for_document(
        &mut self,
        key: &(String, String),
    ) -> Result<()> {
        let owner = self
            .context_record_memory
            .get_mut(key)
            .ok_or_else(|| corrupt_message("semantic document Context memory owner is missing"))?;
        owner.referenced = true;
        Ok(())
    }

    pub(in crate::engine) fn document_context(
        &self,
        tenant: &str,
        hash: &str,
        generation: u64,
    ) -> Option<&ContextRecord> {
        if let Some((record, _)) = self.historical_contexts.get(&generation) {
            return (record.tenant_id == tenant && record.content_hash == hash).then_some(record);
        }
        self.contexts
            .get(&(tenant.to_owned(), hash.to_owned()))
            .filter(|record| record.generation == generation)
    }

    pub(in crate::engine) fn install_context_catalog_admission(
        &mut self,
        admission: ContextCatalogAdmission,
        replaced: Option<ContextRecord>,
    ) -> Result<()> {
        let context = self
            .contexts
            .get(&admission.plan.record_key)
            .ok_or_else(|| corrupt_message("Context catalog admission target is missing"))?;
        let active = self
            .active_contexts
            .get(&admission.plan.active_key)
            .ok_or_else(|| corrupt_message("active Context catalog admission target is missing"))?;
        self.validate_context_catalog_admission(
            &admission,
            &admission.plan.record_key.0,
            context,
            admission.plan.commit_seq,
        )?;
        if active != &context.content_hash {
            return Err(corrupt_message(
                "Context catalog admission does not match applied State",
            ));
        }
        let old_owner = self.context_record_memory.insert(
            admission.plan.record_key,
            ContextRecordOwner {
                memory: admission.record_owner,
                referenced: false,
            },
        );
        if let (Some(record), Some(owner)) = (replaced, old_owner)
            && owner.referenced
        {
            self.historical_contexts
                .insert(record.generation, (record, owner.memory));
        }
        self.active_context_memory
            .insert(admission.plan.active_key, admission.active_owner);
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::engine) fn context_catalog_memory_bytes(
        &self,
        tenant: &str,
        context_hash: &str,
        context_id: &str,
    ) -> (usize, usize) {
        (
            self.context_record_memory
                .get(&(tenant.to_owned(), context_hash.to_owned()))
                .map_or(0, |owner| owner.memory.bytes()),
            self.active_context_memory
                .get(&(tenant.to_owned(), context_id.to_owned()))
                .map_or(0, cognivium_common::MemoryReservation::bytes),
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn shape_set_catalog_memory_bytes(
        &self,
        tenant: &str,
        shape_set_id: &str,
        generation: u64,
    ) -> usize {
        self.shape_set_memory
            .get(&(tenant.to_owned(), shape_set_id.to_owned(), generation))
            .map_or(0, cognivium_common::MemoryReservation::bytes)
    }

    #[cfg(test)]
    pub(in crate::engine) fn shape_set_active_catalog_memory_bytes(
        &self,
        tenant: &str,
        shape_set_id: &str,
    ) -> usize {
        self.active_shape_set_memory
            .get(&(tenant.to_owned(), shape_set_id.to_owned()))
            .map_or(0, cognivium_common::MemoryReservation::bytes)
    }

    #[cfg(test)]
    pub(in crate::engine) fn ontology_catalog_memory_bytes(
        &self,
        tenant: &str,
        ontology_id: &str,
        generation: u64,
    ) -> usize {
        self.ontology_memory
            .get(&(tenant.to_owned(), ontology_id.to_owned(), generation))
            .map_or(0, cognivium_common::MemoryReservation::bytes)
    }

    #[cfg(test)]
    pub(in crate::engine) fn projection_set_catalog_memory_bytes(
        &self,
        tenant: &str,
        projection_set_id: &str,
        generation: u64,
    ) -> usize {
        self.projection_set_memory
            .get(&(tenant.to_owned(), projection_set_id.to_owned(), generation))
            .map_or(0, cognivium_common::MemoryReservation::bytes)
    }

    #[cfg(test)]
    pub(in crate::engine) fn ontology_active_catalog_memory_bytes(
        &self,
        tenant: &str,
        ontology_id: &str,
    ) -> usize {
        self.active_ontology_memory
            .get(&(tenant.to_owned(), ontology_id.to_owned()))
            .map_or(0, cognivium_common::MemoryReservation::bytes)
    }

    #[cfg(test)]
    pub(in crate::engine) fn projection_set_active_catalog_memory_bytes(
        &self,
        tenant: &str,
        projection_set_id: &str,
    ) -> usize {
        self.active_projection_set_memory
            .get(&(tenant.to_owned(), projection_set_id.to_owned()))
            .map_or(0, cognivium_common::MemoryReservation::bytes)
    }

    pub(in crate::engine) fn prepare_semantic_document_state_admission(
        &self,
        tenant: &str,
        document: &SemanticDocumentRecord,
        derived: &[DerivedSemanticRecord],
        commit_seq: u64,
    ) -> Result<SemanticDocumentStateAdmission> {
        let plan = semantic_state_memory::plan(tenant, document, derived, commit_seq)?;
        let mut history_owner = self
            .catalog_memory()?
            .reserve(plan.total_bytes()?)
            .map_err(|error| Error::Backpressure {
                code: "SEMANTIC_STATE_MEMORY".into(),
                message: format!(
                    "semantic document State retained memory is exhausted: {}",
                    error.message
                ),
            })?;
        let current_owner = history_owner
            .split_off(plan.current_bytes)
            .map_err(storage_error)?;
        Ok(SemanticDocumentStateAdmission {
            plan,
            history_owner,
            current_owner,
        })
    }

    pub(in crate::engine) fn install_semantic_document_state_admission(
        &mut self,
        admission: SemanticDocumentStateAdmission,
    ) -> Result<()> {
        let current = self
            .semantic_documents
            .get(&admission.plan.document_id)
            .ok_or_else(|| {
                corrupt_message("semantic document State admission target is missing")
            })?;
        if current.version != admission.plan.version
            || current.system_from != admission.plan.commit_seq
            || self
                .semantic_document_versions
                .last()
                .is_none_or(|document| {
                    document.id != admission.plan.document_id
                        || document.version != admission.plan.version
                        || document.system_from != admission.plan.commit_seq
                })
        {
            return Err(corrupt_message(
                "semantic document State admission target differs from applied version",
            ));
        }
        self.semantic_document_history_memory
            .push(admission.history_owner);
        self.semantic_document_current_memory
            .insert(admission.plan.document_id, admission.current_owner);
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::engine) fn semantic_document_history_memory_bytes(&self) -> usize {
        self.semantic_document_history_memory
            .iter()
            .map(cognivium_common::MemoryReservation::bytes)
            .sum()
    }

    #[cfg(test)]
    pub(in crate::engine) fn semantic_document_history_memory_by_version(&self) -> Vec<usize> {
        self.semantic_document_history_memory
            .iter()
            .map(cognivium_common::MemoryReservation::bytes)
            .collect()
    }

    #[cfg(test)]
    pub(in crate::engine) fn semantic_document_current_memory_bytes(&self, id: &str) -> usize {
        self.semantic_document_current_memory
            .get(id)
            .map_or(0, cognivium_common::MemoryReservation::bytes)
    }

    pub(in crate::engine) fn prepare_projection_rows_admission(
        &self,
        tenant: &str,
        projection_set_id: &str,
        generation: u64,
        rows: &[TypedProjectionRecord],
    ) -> Result<Option<ProjectionRowsAdmission>> {
        if rows.is_empty() {
            return Ok(None);
        }
        let key = (tenant.to_owned(), projection_set_id.to_owned(), generation);
        if self.projection_row_memory.contains_key(&key) {
            return Err(corrupt_message(
                "ProjectionSet State memory owner is already installed",
            ));
        }
        let bytes = typed_projection_rows_retained_bytes(rows)?;
        let owner = self
            .catalog_memory()?
            .reserve(bytes)
            .map_err(|error| Error::Backpressure {
                code: "PROJECTION_MEMORY".into(),
                message: format!(
                    "ProjectionSet State retained memory is exhausted: {}",
                    error.message
                ),
            })?;
        Ok(Some(ProjectionRowsAdmission { key, owner }))
    }

    pub(in crate::engine) fn install_projection_rows_admission(
        &mut self,
        admission: ProjectionRowsAdmission,
    ) -> Result<()> {
        match self.projection_row_memory.entry(admission.key) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(vec![admission.owner]);
                Ok(())
            }
            std::collections::btree_map::Entry::Occupied(_) => Err(corrupt_message(
                "ProjectionSet State memory owner is duplicate",
            )),
        }
    }

    pub(in crate::engine) fn prepare_projection_rows_delta_admission(
        &self,
        tenant: &str,
        document: &SemanticDocumentRecord,
        rows: &[TypedProjectionRecord],
        commit_seq: u64,
    ) -> Result<Option<ProjectionRowsDeltaAdmission>> {
        if rows.is_empty() {
            return Ok(None);
        }
        let key = projection_rows_delta_key(tenant, document, rows, commit_seq)?;
        if self
            .active_projection_sets
            .get(&(key.0.clone(), key.1.clone()))
            .copied()
            != Some(key.2)
            || self
                .projection_sets
                .get(&key)
                .is_none_or(|record| record.status != ProjectionGenerationStatus::Active)
        {
            return Err(corrupt_message(
                "semantic document ProjectionSet delta is not active",
            ));
        }
        let bytes = typed_projection_rows_retained_bytes(rows)?;
        let owner = self
            .catalog_memory()?
            .reserve(bytes)
            .map_err(|error| Error::Backpressure {
                code: "PROJECTION_MEMORY".into(),
                message: format!(
                    "ProjectionSet State delta memory is exhausted: {}",
                    error.message
                ),
            })?;
        Ok(Some(ProjectionRowsDeltaAdmission {
            key,
            commit_seq,
            owner,
        }))
    }

    pub(in crate::engine) fn install_projection_rows_delta_admission(
        &mut self,
        admission: ProjectionRowsDeltaAdmission,
    ) {
        self.projection_row_memory
            .entry(admission.key)
            .or_default()
            .push(admission.owner);
    }

    #[cfg(test)]
    pub(in crate::engine) fn projection_row_memory_bytes(
        &self,
        tenant: &str,
        projection_set_id: &str,
        generation: u64,
    ) -> usize {
        self.projection_row_memory
            .get(&(tenant.to_owned(), projection_set_id.to_owned(), generation))
            .map_or(0, |owners| owners.iter().map(|owner| owner.bytes()).sum())
    }
}

fn projection_rows_delta_key(
    tenant: &str,
    document: &SemanticDocumentRecord,
    rows: &[TypedProjectionRecord],
    commit_seq: u64,
) -> Result<ProjectionGenerationKey> {
    let projection_set_id = document.projection_set_id.as_deref().ok_or_else(|| {
        corrupt_message("semantic document ProjectionSet delta is missing its set ID")
    })?;
    let generation = document.projection_generation.ok_or_else(|| {
        corrupt_message("semantic document ProjectionSet delta is missing its generation")
    })?;
    if document.projection_status != SemanticProjectionStatus::Succeeded
        || document.tenant_id != tenant
        || document.system_from != commit_seq
        || rows.iter().any(|row| {
            row.tenant_id != tenant
                || row.semantic_document_id != document.id
                || row.semantic_document_version != document.version
                || row.projection_set_id != projection_set_id
                || row.projection_generation != generation
                || row.system_from != commit_seq
                || row.system_to.is_some()
        })
    {
        return Err(corrupt_message(
            "semantic document ProjectionSet delta binding is inconsistent",
        ));
    }
    Ok((tenant.to_owned(), projection_set_id.to_owned(), generation))
}

#[cfg(test)]
mod context_catalog_tests {
    use super::*;

    fn context(context_id: &str, content_hash: &str, generation: u64) -> ContextRecord {
        ContextRecord {
            context_id: context_id.into(),
            tenant_id: "tenant-a".into(),
            content_hash: content_hash.into(),
            document: serde_json::json!({
                "@context": {"name": "https://schema.example/name"}
            }),
            compiled_digest: content_hash.into(),
            processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
            generation,
            registered_at: i64::try_from(generation).unwrap(),
            active: true,
        }
    }

    fn apply_context(state: &mut SemanticState, context: ContextRecord) -> Result<(usize, usize)> {
        let admission =
            state.prepare_context_catalog_admission("tenant-a", &context, context.generation)?;
        state.active_contexts.insert(
            ("tenant-a".into(), context.context_id.clone()),
            context.content_hash.clone(),
        );
        let replaced = state.contexts.insert(
            ("tenant-a".into(), context.content_hash.clone()),
            context.clone(),
        );
        state.install_context_catalog_admission(admission, replaced)?;
        Ok(state.context_catalog_memory_bytes(
            "tenant-a",
            &context.content_hash,
            &context.context_id,
        ))
    }

    #[test]
    fn context_catalog_admission_is_exact_replaceable_and_released() {
        let first = context("context-a", "blake3:first", 1);
        let (record_bytes, active_bytes) =
            context_registration_memory::catalog_memory_bytes("tenant-a", &first).unwrap();
        let total = record_bytes + active_bytes;
        let short = cognivium_common::SharedMemoryBudget::new(total - 1);
        let short_state = SemanticState::with_catalog_memory(&short);
        assert!(matches!(
            short_state.prepare_context_catalog_admission("tenant-a", &first, 1),
            Err(Error::Backpressure { ref code, .. }) if code == "SEMANTIC_CATALOG_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let parent = cognivium_common::SharedMemoryBudget::new(total * 4);
        let mut state = SemanticState::with_catalog_memory(&parent);
        assert_eq!(
            apply_context(&mut state, first.clone()).unwrap(),
            (record_bytes, active_bytes)
        );
        assert_eq!(parent.usage().used, total);

        let replacement = ContextRecord {
            generation: 2,
            registered_at: 2,
            ..first
        };
        assert_eq!(
            apply_context(&mut state, replacement).unwrap(),
            (record_bytes, active_bytes)
        );
        assert_eq!(parent.usage().used, total);

        let switched = context("context-a", "blake3:second", 3);
        let (second_record_bytes, second_active_bytes) =
            apply_context(&mut state, switched).unwrap();
        assert_eq!(
            parent.usage().used,
            record_bytes + second_record_bytes + second_active_bytes
        );
        drop(state);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn context_catalog_is_ordered_and_schema_revision_is_strictly_monotonic() {
        let parent = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
        let mut state = SemanticState::with_catalog_memory(&parent);
        apply_context(&mut state, context("context-z", "blake3:z", 1)).unwrap();
        apply_context(&mut state, context("context-a", "blake3:a", 2)).unwrap();
        let keys: Vec<_> = state.contexts.keys().cloned().collect();
        assert_eq!(
            keys,
            vec![
                ("tenant-a".into(), "blake3:a".into()),
                ("tenant-a".into(), "blake3:z".into()),
            ]
        );

        assert_eq!(state.schema_catalog_revision(), 0);
        state.advance_schema_catalog_revision(7).unwrap();
        assert_eq!(state.schema_catalog_revision(), 7);
        assert!(state.advance_schema_catalog_revision(7).is_err());
        assert!(state.advance_schema_catalog_revision(6).is_err());
        assert_eq!(state.schema_catalog_revision(), 7);
    }

    fn shape_registration(
        generation: u64,
        commit_seq: u64,
    ) -> (
        ManagementRecord,
        shape_set_registration_memory::ShapeSetCompiledAdmission,
    ) {
        let request = ShapeSetRegistrationRequest {
            shape_set_id: "service-contract".into(),
            document: serde_json::json!({"shapes": [{
                "shape_id": "service",
                "target": "entity",
                "properties": [{"path": "state", "datatype": "string"}]
            }]}),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        };
        let memory = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
        let deadline = Deadline::after(Duration::from_secs(1));
        let (record, operation) = semantic::prepare_shape_set_registration(
            "tenant-a",
            &format!("shape-{generation}"),
            &request,
            deadline,
            None,
            &memory,
        )
        .unwrap()
        .into_record(
            "tenant-a",
            &format!("shape-{generation}"),
            &request,
            generation,
            commit_seq,
            i64::try_from(commit_seq).unwrap(),
            None,
        )
        .unwrap();
        let compiled = operation.into_compiled(&record).unwrap();
        (record, compiled)
    }

    fn apply_shape_registration(
        state: &mut SemanticState,
        record: &ManagementRecord,
        compiled: shape_set_registration_memory::ShapeSetCompiledAdmission,
    ) -> Result<usize> {
        let admission = state.prepare_shape_set_catalog_admission(record, compiled)?;
        let (key, compiled, owner) =
            state.consume_shape_set_catalog_admission(admission, record)?;
        let ManagementOperation::RegisterShapeSet { shape_set } = &record.operation else {
            unreachable!()
        };
        let bytes = owner.bytes();
        state.compiled_shapes.insert(key.clone(), compiled);
        state.shape_sets.insert(key.clone(), shape_set.clone());
        state.install_shape_set_catalog_owner(key, owner);
        Ok(bytes)
    }

    #[test]
    fn shape_set_catalog_admission_is_exact_accumulative_and_released() {
        let (record, compiled) = shape_registration(1, 1);
        let ManagementOperation::RegisterShapeSet { shape_set } = &record.operation else {
            unreachable!()
        };
        let bytes = shape_set_registration_memory::catalog_memory_bytes(
            "tenant-a",
            shape_set,
            compiled.compiled(),
        )
        .unwrap();
        let short = cognivium_common::SharedMemoryBudget::new(bytes - 1);
        let short_state = SemanticState::with_catalog_memory(&short);
        assert!(matches!(
            short_state.prepare_shape_set_catalog_admission(&record, compiled),
            Err(Error::Backpressure { ref code, .. }) if code == "SEMANTIC_CATALOG_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let parent = cognivium_common::SharedMemoryBudget::new(bytes * 3);
        let mut state = SemanticState::with_catalog_memory(&parent);
        let (first_record, first_compiled) = shape_registration(1, 1);
        assert_eq!(
            apply_shape_registration(&mut state, &first_record, first_compiled).unwrap(),
            bytes
        );
        assert_eq!(parent.usage().used, bytes);
        let (second_record, second_compiled) = shape_registration(2, 2);
        let second_bytes =
            apply_shape_registration(&mut state, &second_record, second_compiled).unwrap();
        assert_eq!(parent.usage().used, bytes + second_bytes);
        assert_eq!(
            state.shape_set_catalog_memory_bytes("tenant-a", "service-contract", 1),
            bytes
        );
        assert_eq!(
            state.shape_set_catalog_memory_bytes("tenant-a", "service-contract", 2),
            second_bytes
        );
        drop(state);
        assert_eq!(parent.usage().used, 0);
    }

    fn ontology_registration(
        generation: u64,
        commit_seq: u64,
    ) -> (
        ManagementRecord,
        ontology_registration_memory::OntologyCompiledAdmission,
    ) {
        let request = OntologyRegistrationRequest {
            ontology_id: "people".into(),
            document: serde_json::json!({"axioms": [
                {"kind": "subclass", "subject": "urn:type:Employee", "object": "urn:type:Person"},
                {"kind": "domain", "subject": "urn:worksFor", "object": "urn:type:Employee"}
            ]}),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        };
        let memory = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
        let deadline = Deadline::after(Duration::from_secs(2));
        let (record, operation) = semantic::prepare_ontology_registration(
            "tenant-a",
            &format!("ontology-{generation}"),
            &request,
            deadline,
            None,
            &memory,
        )
        .unwrap()
        .into_record(
            "tenant-a",
            &format!("ontology-{generation}"),
            &request,
            generation,
            commit_seq,
            i64::try_from(commit_seq).unwrap(),
            None,
        )
        .unwrap();
        let compiled = operation.into_compiled(&record).unwrap();
        (record, compiled)
    }

    fn apply_ontology_registration(
        state: &mut SemanticState,
        record: &ManagementRecord,
        compiled: ontology_registration_memory::OntologyCompiledAdmission,
    ) -> Result<usize> {
        let admission = state.prepare_ontology_catalog_admission(record, compiled)?;
        let (key, compiled, owner) = state.consume_ontology_catalog_admission(admission, record)?;
        let ManagementOperation::RegisterOntology { ontology } = &record.operation else {
            unreachable!()
        };
        let bytes = owner.bytes();
        state.compiled_ontologies.insert(key.clone(), compiled);
        state.ontologies.insert(key.clone(), ontology.clone());
        state.install_ontology_catalog_owner(key, owner);
        Ok(bytes)
    }

    #[test]
    fn ontology_catalog_admission_is_exact_accumulative_bound_and_released() {
        let (record, compiled) = ontology_registration(1, 1);
        let ManagementOperation::RegisterOntology { ontology } = &record.operation else {
            unreachable!()
        };
        let bytes = ontology_registration_memory::catalog_memory_bytes(
            "tenant-a",
            ontology,
            compiled.compiled(),
        )
        .unwrap();
        let short = cognivium_common::SharedMemoryBudget::new(bytes - 1);
        let short_state = SemanticState::with_catalog_memory(&short);
        assert!(matches!(
            short_state.prepare_ontology_catalog_admission(&record, compiled),
            Err(Error::Backpressure { ref code, .. }) if code == "SEMANTIC_CATALOG_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let tamper_parent = cognivium_common::SharedMemoryBudget::new(bytes);
        let tamper_state = SemanticState::with_catalog_memory(&tamper_parent);
        let (tamper_record, tamper_compiled) = ontology_registration(1, 1);
        let tamper_admission = tamper_state
            .prepare_ontology_catalog_admission(&tamper_record, tamper_compiled)
            .unwrap();
        let mut changed = tamper_record;
        let ManagementOperation::RegisterOntology { ontology } = &mut changed.operation else {
            unreachable!()
        };
        ontology.generation = 2;
        assert!(matches!(
            tamper_state.validate_ontology_catalog_admission(&tamper_admission, &changed),
            Err(Error::Corruption { .. })
        ));
        drop(tamper_admission);
        assert_eq!(tamper_parent.usage().used, 0);

        let parent = cognivium_common::SharedMemoryBudget::new(bytes * 3);
        let mut state = SemanticState::with_catalog_memory(&parent);
        let (first_record, first_compiled) = ontology_registration(1, 1);
        assert_eq!(
            apply_ontology_registration(&mut state, &first_record, first_compiled).unwrap(),
            bytes
        );
        assert_eq!(parent.usage().used, bytes);
        let (second_record, second_compiled) = ontology_registration(2, 2);
        let second_bytes =
            apply_ontology_registration(&mut state, &second_record, second_compiled).unwrap();
        assert_eq!(parent.usage().used, bytes + second_bytes);
        assert_eq!(
            state.ontology_catalog_memory_bytes("tenant-a", "people", 1),
            bytes
        );
        assert_eq!(
            state.ontology_catalog_memory_bytes("tenant-a", "people", 2),
            second_bytes
        );
        drop(state);
        assert_eq!(parent.usage().used, 0);
    }

    fn projection_set_registration(
        generation: u64,
        commit_seq: u64,
    ) -> (
        ManagementRecord,
        projection_set_registration_memory::ProjectionSetCompiledAdmission,
    ) {
        let request = ProjectionSetRegistrationRequest {
            projection_set_id: "people-view".into(),
            document: serde_json::json!({"rules": [{
                "rule_id": format!("person-v{generation}"),
                "target_type": "urn:type:Person",
                "target_kind": "entity",
                "fields": [{
                    "source": "@id",
                    "target": "id",
                    "datatype": "iri",
                    "cardinality": "one",
                    "required": true
                }]
            }]}),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        };
        let memory = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
        let deadline = Deadline::after(Duration::from_secs(1));
        let (record, operation) = semantic::prepare_projection_set_registration(
            "tenant-a",
            &format!("projection-{generation}"),
            &request,
            deadline,
            None,
            &memory,
        )
        .unwrap()
        .into_record(
            "tenant-a",
            &format!("projection-{generation}"),
            &request,
            generation,
            commit_seq,
            i64::try_from(commit_seq).unwrap(),
            None,
        )
        .unwrap();
        let compiled = operation.into_compiled(&record).unwrap();
        (record, compiled)
    }

    fn apply_projection_set_registration(
        state: &mut SemanticState,
        record: &ManagementRecord,
        compiled: projection_set_registration_memory::ProjectionSetCompiledAdmission,
    ) -> Result<usize> {
        let admission = state.prepare_projection_set_catalog_admission(record, compiled)?;
        let (key, compiled, owner) =
            state.consume_projection_set_catalog_admission(admission, record)?;
        let ManagementOperation::RegisterProjectionSet { projection_set } = &record.operation
        else {
            unreachable!()
        };
        let bytes = owner.bytes();
        state.compiled_projection_sets.insert(key.clone(), compiled);
        state
            .projection_sets
            .insert(key.clone(), projection_set.clone());
        state.install_projection_set_catalog_owner(key, owner);
        Ok(bytes)
    }

    #[test]
    fn projection_set_catalog_admission_reserves_build_digest_and_releases() {
        let (record, compiled) = projection_set_registration(1, 1);
        let ManagementOperation::RegisterProjectionSet { projection_set } = &record.operation
        else {
            unreachable!()
        };
        let bytes = projection_set_registration_memory::catalog_memory_bytes(
            "tenant-a",
            projection_set,
            compiled.compiled(),
        )
        .unwrap();
        let short = cognivium_common::SharedMemoryBudget::new(bytes - 1);
        let short_state = SemanticState::with_catalog_memory(&short);
        assert!(matches!(
            short_state.prepare_projection_set_catalog_admission(&record, compiled),
            Err(Error::Backpressure { ref code, .. }) if code == "SEMANTIC_CATALOG_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let parent = cognivium_common::SharedMemoryBudget::new(bytes * 3);
        let mut state = SemanticState::with_catalog_memory(&parent);
        let (first_record, first_compiled) = projection_set_registration(1, 1);
        assert_eq!(
            apply_projection_set_registration(&mut state, &first_record, first_compiled).unwrap(),
            bytes
        );
        let first_key = ("tenant-a".into(), "people-view".into(), 1);
        let first = state.projection_sets.get_mut(&first_key).unwrap();
        first.status = ProjectionGenerationStatus::Ready;
        first.result_digest = Some(format!("blake3:{}", "0".repeat(64)));
        state
            .validate_projection_set_catalog_owner(&first_key)
            .unwrap();
        assert_eq!(parent.usage().used, bytes);

        let (second_record, second_compiled) = projection_set_registration(2, 2);
        let second_bytes =
            apply_projection_set_registration(&mut state, &second_record, second_compiled).unwrap();
        assert_eq!(parent.usage().used, bytes + second_bytes);
        assert_eq!(
            state.projection_set_catalog_memory_bytes("tenant-a", "people-view", 1),
            bytes
        );
        assert_eq!(
            state.projection_set_catalog_memory_bytes("tenant-a", "people-view", 2),
            second_bytes
        );
        drop(state);
        assert_eq!(parent.usage().used, 0);
    }

    fn shape_activation(
        generation: u64,
        expected_active_generation: Option<u64>,
        commit_seq: u64,
    ) -> ManagementRecord {
        shape_set_activation::shape_set_activation_record(
            "tenant-a",
            "service-contract",
            &format!("activate-{generation}"),
            &ShapeSetActivationRequest {
                generation,
                expected_active_generation,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
            commit_seq,
            i64::try_from(commit_seq).unwrap(),
            None,
        )
    }

    fn apply_shape_activation_owner(
        state: &mut SemanticState,
        record: &ManagementRecord,
    ) -> Result<()> {
        let admission = state.prepare_shape_set_active_catalog_admission(record)?;
        let (key, owner) = state.consume_shape_set_active_catalog_admission(admission, record)?;
        let ManagementOperation::ActivateShapeSet { generation, .. } = &record.operation else {
            unreachable!()
        };
        state.active_shape_sets.insert(key.clone(), *generation);
        state.install_shape_set_active_catalog_owner(key, owner)
    }

    #[test]
    fn shape_set_active_catalog_admission_is_exact_reused_bound_and_released() {
        let first = shape_activation(1, None, 1);
        let bytes = shape_set_activation_memory::active_catalog_memory_bytes(
            "tenant-a",
            "service-contract",
        )
        .unwrap();
        let short = cognivium_common::SharedMemoryBudget::new(bytes - 1);
        let short_state = SemanticState::with_catalog_memory(&short);
        assert!(matches!(
            short_state.prepare_shape_set_active_catalog_admission(&first),
            Err(Error::Backpressure { ref code, .. }) if code == "SEMANTIC_CATALOG_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let tamper_memory = cognivium_common::SharedMemoryBudget::new(bytes);
        let tamper_state = SemanticState::with_catalog_memory(&tamper_memory);
        let tamper_admission = tamper_state
            .prepare_shape_set_active_catalog_admission(&first)
            .unwrap();
        let mut tampered = first.clone();
        tampered.audit.subject = "other-admin".into();
        assert!(matches!(
            tamper_state.validate_shape_set_active_catalog_admission(&tamper_admission, &tampered),
            Err(Error::Corruption { .. })
        ));
        drop(tamper_admission);
        assert_eq!(tamper_memory.usage().used, 0);

        let parent = cognivium_common::SharedMemoryBudget::new(bytes);
        let mut state = SemanticState::with_catalog_memory(&parent);
        apply_shape_activation_owner(&mut state, &first).unwrap();
        assert_eq!(parent.usage().used, bytes);
        assert_eq!(
            state.shape_set_active_catalog_memory_bytes("tenant-a", "service-contract"),
            bytes
        );

        let second = shape_activation(2, Some(1), 2);
        apply_shape_activation_owner(&mut state, &second).unwrap();
        assert_eq!(parent.usage().used, bytes);
        assert_eq!(
            state
                .active_shape_sets
                .get(&("tenant-a".to_owned(), "service-contract".to_owned())),
            Some(&2)
        );

        let inconsistent_parent = cognivium_common::SharedMemoryBudget::new(bytes);
        let mut inconsistent = SemanticState::with_catalog_memory(&inconsistent_parent);
        inconsistent
            .active_shape_sets
            .insert(("tenant-a".to_owned(), "service-contract".to_owned()), 1);
        assert!(matches!(
            inconsistent.prepare_shape_set_active_catalog_admission(&second),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(inconsistent_parent.usage().used, 0);

        drop(state);
        assert_eq!(parent.usage().used, 0);
    }

    fn ontology_activation(
        generation: u64,
        expected_active_generation: Option<u64>,
        commit_seq: u64,
    ) -> ManagementRecord {
        ontology_activation::ontology_activation_record(
            "tenant-a",
            "people",
            &format!("ontology-activate-{generation}"),
            &OntologyActivationRequest {
                generation,
                expected_active_generation,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
            commit_seq,
            i64::try_from(commit_seq).unwrap(),
            None,
        )
    }

    fn apply_ontology_activation_owner(
        state: &mut SemanticState,
        record: &ManagementRecord,
    ) -> Result<()> {
        let admission = state.prepare_ontology_active_catalog_admission(record)?;
        let (key, owner) = state.consume_ontology_active_catalog_admission(admission, record)?;
        let ManagementOperation::ActivateOntology { generation, .. } = &record.operation else {
            unreachable!()
        };
        state.active_ontologies.insert(key.clone(), *generation);
        state.install_ontology_active_catalog_owner(key, owner)
    }

    #[test]
    fn ontology_active_catalog_admission_is_exact_reused_bound_and_released() {
        let first = ontology_activation(1, None, 1);
        let bytes =
            ontology_activation_memory::active_catalog_memory_bytes("tenant-a", "people").unwrap();
        let short = cognivium_common::SharedMemoryBudget::new(bytes - 1);
        let short_state = SemanticState::with_catalog_memory(&short);
        assert!(matches!(
            short_state.prepare_ontology_active_catalog_admission(&first),
            Err(Error::Backpressure { ref code, .. }) if code == "SEMANTIC_CATALOG_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let tamper_memory = cognivium_common::SharedMemoryBudget::new(bytes);
        let tamper_state = SemanticState::with_catalog_memory(&tamper_memory);
        let tamper_admission = tamper_state
            .prepare_ontology_active_catalog_admission(&first)
            .unwrap();
        let mut tampered = first.clone();
        tampered.audit.subject = "other-admin".into();
        assert!(matches!(
            tamper_state.validate_ontology_active_catalog_admission(&tamper_admission, &tampered),
            Err(Error::Corruption { .. })
        ));
        drop(tamper_admission);
        assert_eq!(tamper_memory.usage().used, 0);

        let parent = cognivium_common::SharedMemoryBudget::new(bytes);
        let mut state = SemanticState::with_catalog_memory(&parent);
        apply_ontology_activation_owner(&mut state, &first).unwrap();
        assert_eq!(parent.usage().used, bytes);
        assert_eq!(
            state.ontology_active_catalog_memory_bytes("tenant-a", "people"),
            bytes
        );

        let second = ontology_activation(2, Some(1), 2);
        apply_ontology_activation_owner(&mut state, &second).unwrap();
        assert_eq!(parent.usage().used, bytes);
        assert_eq!(
            state
                .active_ontologies
                .get(&("tenant-a".to_owned(), "people".to_owned())),
            Some(&2)
        );

        let inconsistent_parent = cognivium_common::SharedMemoryBudget::new(bytes);
        let mut inconsistent = SemanticState::with_catalog_memory(&inconsistent_parent);
        inconsistent
            .active_ontologies
            .insert(("tenant-a".to_owned(), "people".to_owned()), 1);
        assert!(matches!(
            inconsistent.prepare_ontology_active_catalog_admission(&second),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(inconsistent_parent.usage().used, 0);

        drop(state);
        assert_eq!(parent.usage().used, 0);
    }

    fn projection_set_activation(
        generation: u64,
        expected_active_generation: Option<u64>,
        commit_seq: u64,
    ) -> ManagementRecord {
        projection_set_activation::projection_set_activation_record(
            "tenant-a",
            "people-view",
            &format!("projection-activate-{generation}"),
            &ProjectionSetActivationRequest {
                generation,
                expected_active_generation,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
            commit_seq,
            i64::try_from(commit_seq).unwrap(),
            None,
        )
    }

    fn apply_projection_set_activation_owner(
        state: &mut SemanticState,
        record: &ManagementRecord,
    ) -> Result<()> {
        let admission = state.prepare_projection_set_active_catalog_admission(record)?;
        let (key, owner) =
            state.consume_projection_set_active_catalog_admission(admission, record)?;
        let ManagementOperation::ActivateProjectionSet { generation, .. } = &record.operation
        else {
            unreachable!()
        };
        state
            .active_projection_sets
            .insert(key.clone(), *generation);
        state.install_projection_set_active_catalog_owner(key, owner)
    }

    #[test]
    fn projection_set_active_catalog_admission_is_exact_reused_bound_and_released() {
        let first = projection_set_activation(1, None, 1);
        let bytes = projection_set_activation_memory::active_catalog_memory_bytes(
            "tenant-a",
            "people-view",
        )
        .unwrap();
        let short = cognivium_common::SharedMemoryBudget::new(bytes - 1);
        let short_state = SemanticState::with_catalog_memory(&short);
        assert!(matches!(
            short_state.prepare_projection_set_active_catalog_admission(&first),
            Err(Error::Backpressure { ref code, .. }) if code == "SEMANTIC_CATALOG_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let tamper_memory = cognivium_common::SharedMemoryBudget::new(bytes);
        let tamper_state = SemanticState::with_catalog_memory(&tamper_memory);
        let tamper_admission = tamper_state
            .prepare_projection_set_active_catalog_admission(&first)
            .unwrap();
        let mut tampered = first.clone();
        tampered.audit.subject = "other-admin".into();
        assert!(matches!(
            tamper_state
                .validate_projection_set_active_catalog_admission(&tamper_admission, &tampered),
            Err(Error::Corruption { .. })
        ));
        drop(tamper_admission);
        assert_eq!(tamper_memory.usage().used, 0);

        let parent = cognivium_common::SharedMemoryBudget::new(bytes);
        let mut state = SemanticState::with_catalog_memory(&parent);
        apply_projection_set_activation_owner(&mut state, &first).unwrap();
        assert_eq!(parent.usage().used, bytes);
        assert_eq!(
            state.projection_set_active_catalog_memory_bytes("tenant-a", "people-view"),
            bytes
        );

        let second = projection_set_activation(2, Some(1), 2);
        apply_projection_set_activation_owner(&mut state, &second).unwrap();
        assert_eq!(parent.usage().used, bytes);
        assert_eq!(
            state
                .active_projection_sets
                .get(&("tenant-a".to_owned(), "people-view".to_owned())),
            Some(&2)
        );

        let inconsistent_parent = cognivium_common::SharedMemoryBudget::new(bytes);
        let mut inconsistent = SemanticState::with_catalog_memory(&inconsistent_parent);
        inconsistent
            .active_projection_sets
            .insert(("tenant-a".to_owned(), "people-view".to_owned()), 1);
        assert!(matches!(
            inconsistent.prepare_projection_set_active_catalog_admission(&second),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(inconsistent_parent.usage().used, 0);

        drop(state);
        assert_eq!(parent.usage().used, 0);
    }
}
