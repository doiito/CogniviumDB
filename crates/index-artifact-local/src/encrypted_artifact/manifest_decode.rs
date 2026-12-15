//! Private structural parser. Its result carries no Catalog authentication.
use super::*;
impl EncryptedArtifactManifest {
    pub(super) fn decode_untrusted(bytes: &[u8], limits: EncryptedArtifactLimits) -> Result<Self> {
        limits.validate()?;
        if bytes.is_empty() || bytes.len() > limits.max_manifest_bytes {
            return Err(limit("encrypted artifact manifest exceeds byte limit"));
        }
        let encoded_value: serde_json::Value = serde_json::from_slice(bytes)
            .map_err(|_| corrupt("encrypted artifact manifest encoding is invalid"))?;
        let manifest: EncryptedArtifactManifest = serde_json::from_value(encoded_value.clone())
            .map_err(|_| corrupt("encrypted artifact manifest encoding is invalid"))?;
        if serde_json::to_value(&manifest)
            .map_err(|_| corrupt("encrypted artifact manifest encoding is invalid"))?
            != encoded_value
        {
            return Err(corrupt(
                "encrypted artifact manifest contains unsupported fields",
            ));
        }
        validate_digest(&manifest.manifest_digest)
            .map_err(|_| corrupt("encrypted artifact manifest digest is invalid"))?;
        let body_bytes = serde_json::to_vec(&manifest.body)
            .map_err(|_| corrupt("encrypted artifact manifest encoding is invalid"))?;
        let actual = Digest::blake3(&body_bytes);
        if manifest.manifest_digest != actual {
            return Err(corrupt("encrypted artifact manifest digest differs"));
        }
        Ok(manifest)
    }
}
