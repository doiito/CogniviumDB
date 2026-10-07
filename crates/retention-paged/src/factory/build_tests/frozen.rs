use super::*;
use std::sync::atomic::AtomicBool;

#[derive(Debug)]
struct Factory {
    inner: Arc<PagedRetentionFactory>,
    mutate: Arc<AtomicBool>,
    producer_drift: bool,
    proof_drift: bool,
}
impl RetentionGenerationFactory for Factory {
    fn provider_id(&self) -> &cognivium_types::ProviderId {
        self.inner.provider_id()
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.inner.shares_parent_memory(memory)
    }
    fn bind_configuration(
        &self,
        request: &RetentionBindRequest<'_>,
    ) -> Result<RetentionConfiguration> {
        self.inner.bind_configuration(request)
    }
    fn prepare_open(
        &self,
        request: &RetentionOpenRequest<'_>,
    ) -> Result<Box<dyn RetentionOpenAlgorithm>> {
        self.inner.prepare_open(request)
    }
    fn prepare_build(
        &self,
        request: &RetentionBuildRequest<'_>,
    ) -> Result<Box<dyn RetentionBuildAlgorithm>> {
        let inner = self.inner.prepare_build(request)?;
        let mut bad = inner.plan().clone();
        bad.seed.watermark.policy_generation.0 += 1;
        Ok(Box::new(Algorithm {
            inner,
            bad,
            mutate: self.mutate.clone(),
            producer_drift: self.producer_drift,
            proof_drift: self.proof_drift,
        }))
    }
}

#[derive(Debug)]
struct Algorithm {
    inner: Box<dyn RetentionBuildAlgorithm>,
    bad: RetentionBuildPlan,
    mutate: Arc<AtomicBool>,
    producer_drift: bool,
    proof_drift: bool,
}
impl RetentionBuildAlgorithm for Algorithm {
    fn plan(&self) -> &RetentionBuildPlan {
        if self.mutate.load(Ordering::Relaxed) {
            &self.bad
        } else {
            self.inner.plan()
        }
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.inner.shares_parent_memory(memory)
    }
    fn into_operation(
        self: Box<Self>,
        budget: SharedResourceBudget,
    ) -> Result<RetentionBuildOperation> {
        let mut operation = self.inner.into_operation(budget)?;
        if self.producer_drift {
            operation.producer = Box::new(Producer(operation.producer));
        }
        if self.proof_drift {
            operation.normalizer = Box::new(Normalizer(operation.normalizer));
        }
        Ok(operation)
    }
}
#[derive(Debug)]
struct Producer(Box<dyn ArtifactWorkspaceProducer>);
impl ArtifactWorkspaceProducer for Producer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        let mut p = self.0.plan();
        p.maximum_final_bytes += 1;
        p
    }
    fn validate_seed(&self, seed: &ArtifactManifestSeed) -> Result<()> {
        self.0.validate_seed(seed)
    }
    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        self.0.produce(workspace)
    }
}
#[derive(Debug)]
struct Normalizer(Box<dyn RetentionPublicationNormalizer>);
impl RetentionPublicationNormalizer for Normalizer {
    fn normalize(
        self: Box<Self>,
        output: ArtifactWorkspaceBuildOutput,
    ) -> Result<RetentionPublicationProof> {
        let mut proof = self.0.normalize(output)?;
        proof.authority.head += 1;
        Ok(proof)
    }
}

#[test]
fn frozen_plan_producer_and_normalized_proof_drift_cannot_return_candidates() {
    for case in 0..3 {
        let fixture = Fixture::new(false, 64 * 1024 * 1024);
        let mutate = Arc::new(AtomicBool::new(false));
        let mut registry = RetentionFactoryRegistryBuilder::new(&fixture.memory).unwrap();
        registry
            .register(Arc::new(Factory {
                inner: fixture.factory.clone(),
                mutate: mutate.clone(),
                producer_drift: case == 1,
                proof_drift: case == 2,
            }))
            .unwrap();
        let registry = registry.freeze();
        let prepared = registry
            .prepare_build(fixture.request(), fixture.verification.clone())
            .unwrap();
        if case == 0 {
            mutate.store(true, Ordering::Relaxed);
        }
        assert!(prepared.publish_and_open(&fixture.store).is_err());
        assert_eq!(
            fixture.store.published.load(Ordering::Relaxed),
            usize::from(case == 2)
        );
        assert_eq!(fixture.store.opened.load(Ordering::Relaxed), 0);
        let memory = fixture.memory.clone();
        drop((fixture, registry));
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn manifest_staging_and_final_seed_tampering_fail_closed() {
    for tamper in 1..=3 {
        let mut fixture = Fixture::new(false, 64 * 1024 * 1024);
        fixture.store.tamper = tamper;
        assert!(
            fixture
                .prepare()
                .unwrap()
                .publish_and_open(&fixture.store)
                .is_err()
        );
        assert_eq!(fixture.store.published.load(Ordering::Relaxed), 1);
        assert_eq!(
            fixture.store.opened.load(Ordering::Relaxed),
            usize::from(tamper == 3)
        );
        assert!(fixture.store.contains(&fixture.seed.key).unwrap());
    }
}

#[test]
fn memory_competition_after_prepare_refuses_before_publication() {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    let prepared = fixture.prepare().unwrap();
    let held = fixture
        .memory
        .reserve(fixture.memory.usage().limit - fixture.memory.usage().used - 1)
        .unwrap();
    assert!(prepared.publish_and_open(&fixture.store).is_err());
    assert_eq!(fixture.store.published.load(Ordering::Relaxed), 0);
    assert_eq!(fixture.store.opened.load(Ordering::Relaxed), 0);
    drop(held);
}
