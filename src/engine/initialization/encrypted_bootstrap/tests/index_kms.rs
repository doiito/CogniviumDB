//! Shared observation of real Index KMS contexts.
use super::rebinding_open::artifact_context;
use super::*;
use cognivium_envelope_crypto::KeyProviderError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    Generate,
    Decrypt,
}
pub(super) type PhaseHook =
    dyn Fn(Phase) -> std::result::Result<(), KeyProviderError> + Send + Sync;

pub(super) fn observe(provider: &BridgeProvider, hook: Arc<PhaseHook>) {
    let generate = hook.clone();
    provider.set_generate_hook(Arc::new(move |context| {
        if artifact_context(context) {
            generate(Phase::Generate)
        } else {
            Ok(())
        }
    }));
    provider.set_decrypt_hook(Arc::new(move |context| {
        if artifact_context(context) {
            hook(Phase::Decrypt)
        } else {
            Ok(())
        }
    }));
}

pub(super) fn observe_wal_control(provider: &BridgeProvider, hook: Arc<PhaseHook>) {
    use cognivium_envelope_crypto::ObjectKind;
    let generated = hook.clone();
    provider.set_generate_hook(Arc::new(move |context| {
        if matches!(context[KMS_CONTEXT_BYTES-1],kind if kind==ObjectKind::Wal as u8 || kind==ObjectKind::Control as u8) {
            generated(Phase::Generate)
        } else {Ok(())}
    }));
    provider.set_decrypt_hook(Arc::new(move |context| {
        if matches!(context[KMS_CONTEXT_BYTES-1],kind if kind==ObjectKind::Wal as u8 || kind==ObjectKind::Control as u8) {
            hook(Phase::Decrypt)
        } else {Ok(())}
    }));
}
