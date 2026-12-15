use super::EncryptedLocalArtifactStore;

impl EncryptedLocalArtifactStore {
    /// Clones the original per-store test controller, without a plaintext facade.
    pub fn reclamation_faults(&self) -> crate::ReclamationFaultController {
        self.store.reclamation_faults.clone()
    }

    /// Installs process-local fault controllers for recovery validation.
    ///
    /// The API only exists in explicit fault-injection builds and does not
    /// expose a production runtime configuration surface.
    pub fn with_fault_controllers(
        mut self,
        publication: crate::PublicationFaultController,
        reclamation: crate::ReclamationFaultController,
    ) -> Self {
        self.store.publication_faults = publication;
        self.store.reclamation_faults = reclamation;
        self
    }
}
