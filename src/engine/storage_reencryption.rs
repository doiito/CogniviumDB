/// Opt-in policy for bounded background Storage key reencryption.
///
/// Key identities and retirement decisions remain part of the immutable
/// encryption profile. This switch only schedules one already authenticated
/// Storage migration window per maintenance tick.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageReencryptionConfig {
    /// Schedule one bounded Storage migration window per maintenance tick.
    pub enabled: bool,
}
