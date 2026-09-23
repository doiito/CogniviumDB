use std::io::{self, Read};

use cognivium_common::{Deadline, Digest, Result, StableError};
use cognivium_replication_local::{
    GenerationRepairManifestResponse, GenerationRepairTransferReceipt, ReplicaGenerationManifest,
};
use reqwest::StatusCode;
use reqwest::blocking::Client;
use reqwest::header::{
    ACCEPT, ACCEPT_ENCODING, AUTHORIZATION, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE,
};

use crate::headers::{exact, required, required_u64};
use crate::repair_protocol::{
    header_bytes, parse_tagged, protocol, protocol_header, retryable_status, transport,
};
use crate::{PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER, ReplicationHttpConfig};

pub const REPAIR_MANIFEST_CONTENT_TYPE: &str =
    "application/vnd.cognivium.repair-generation-manifest+json";
pub const REPAIR_MANIFEST_BODY_DIGEST_HEADER: &str = "x-cognivium-repair-manifest-body-digest";
pub const REPAIR_GENERATION_DIGEST_HEADER: &str = "x-cognivium-repair-generation-digest";
pub const REPAIR_RECEIVER_STATE_DIGEST_HEADER: &str = "x-cognivium-repair-receiver-state-digest";
const REPAIR_MANIFEST_PATH: &str = "v1/replication/repair/generations/current";

pub(crate) fn fetch_current_manifest(
    config: &ReplicationHttpConfig,
    client: &Client,
    deadline: Deadline,
) -> Result<GenerationRepairManifestResponse> {
    deadline.check()?;
    let timeout = deadline.remaining().min(config.request_timeout);
    if timeout.is_zero() {
        return Err(StableError::new(
            "DEADLINE_EXCEEDED",
            "repair HTTP manifest deadline exceeded",
        ));
    }
    let url = config
        .base_url
        .join(REPAIR_MANIFEST_PATH)
        .map_err(|_| protocol("repair HTTP manifest endpoint URL is invalid"))?;
    let request = client
        .get(url)
        .timeout(timeout)
        .header(AUTHORIZATION, format!("Bearer {}", config.bearer_token))
        .header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION)
        .header(ACCEPT, REPAIR_MANIFEST_CONTENT_TYPE)
        .header(ACCEPT_ENCODING, "identity")
        .build()
        .map_err(|_| protocol("repair HTTP manifest request construction failed"))?;
    let request_header_bytes = header_bytes(request.headers())?;
    if request_header_bytes > config.maximum_repair_request_header_bytes {
        return Err(protocol(
            "repair generation manifest request headers exceed configured limit",
        ));
    }
    let mut response = client.execute(request).map_err(transport)?;
    if response.status() != StatusCode::OK {
        let status = response.status();
        return Err(StableError {
            code: "REPLICA_REPAIR_HTTP_STATUS".into(),
            message: format!(
                "repair generation manifest source returned HTTP {}",
                status.as_u16()
            ),
            retryable: retryable_status(status),
        });
    }
    let response_header_bytes = header_bytes(response.headers())?;
    if response_header_bytes > config.maximum_repair_response_header_bytes {
        return Err(protocol(
            "repair generation manifest response headers exceed configured limit",
        ));
    }
    exact(
        response.headers(),
        PROTOCOL_VERSION_HEADER,
        PROTOCOL_VERSION,
    )
    .map_err(protocol_header)?;
    exact(
        response.headers(),
        CONTENT_TYPE.as_str(),
        REPAIR_MANIFEST_CONTENT_TYPE,
    )
    .map_err(protocol_header)?;
    exact(response.headers(), CACHE_CONTROL.as_str(), "no-store").map_err(protocol_header)?;
    if response
        .headers()
        .contains_key(reqwest::header::CONTENT_ENCODING)
    {
        exact(
            response.headers(),
            reqwest::header::CONTENT_ENCODING.as_str(),
            "identity",
        )
        .map_err(protocol_header)?;
    }
    let declared_body_bytes =
        required_u64(response.headers(), CONTENT_LENGTH.as_str()).map_err(protocol_header)?;
    let declared = usize::try_from(declared_body_bytes)
        .ok()
        .filter(|bytes| (1..=config.max_manifest_bytes).contains(bytes))
        .ok_or_else(|| protocol("repair generation manifest body length is invalid"))?;
    let expected_body =
        parse_required_digest(response.headers(), REPAIR_MANIFEST_BODY_DIGEST_HEADER)?;
    let expected_generation =
        parse_required_digest(response.headers(), REPAIR_GENERATION_DIGEST_HEADER)?;
    let expected_receiver =
        parse_required_digest(response.headers(), REPAIR_RECEIVER_STATE_DIGEST_HEADER)?;

    let mut body = Vec::new();
    body.try_reserve_exact(declared)
        .map_err(|_| protocol("repair generation manifest allocation failed"))?;
    body.resize(declared, 0);
    let mut offset = 0;
    while offset < declared {
        deadline.check()?;
        let read = response.read(&mut body[offset..]).map_err(body_io)?;
        if read == 0 {
            return Err(protocol(
                "repair generation manifest ended before Content-Length",
            ));
        }
        offset += read;
    }
    let mut extra = [0_u8; 1];
    if response.read(&mut extra).map_err(body_io)? != 0 {
        return Err(protocol(
            "repair generation manifest exceeds Content-Length",
        ));
    }
    deadline.check()?;
    if Digest::blake3(&body) != expected_body {
        return Err(protocol("repair generation manifest body digest differs"));
    }
    let manifest: ReplicaGenerationManifest = serde_json::from_slice(&body)
        .map_err(|_| protocol("repair generation manifest JSON is invalid"))?;
    manifest
        .validate()
        .map_err(|_| protocol("repair generation manifest identity is invalid"))?;
    if manifest.generation_digest != expected_generation
        || manifest.receiver_state_digest != expected_receiver
    {
        return Err(protocol(
            "repair generation manifest response identity differs",
        ));
    }
    let canonical = serde_json::to_vec(&manifest)
        .map_err(|_| protocol("repair generation manifest canonical encoding failed"))?;
    if canonical != body {
        return Err(protocol(
            "repair generation manifest JSON encoding is not canonical",
        ));
    }
    GenerationRepairManifestResponse::new(
        manifest,
        GenerationRepairTransferReceipt::http_application(
            request_header_bytes,
            0,
            response_header_bytes,
            declared_body_bytes,
        )?,
    )
}

fn parse_required_digest(
    headers: &reqwest::header::HeaderMap,
    name: &'static str,
) -> Result<Digest> {
    parse_tagged(required(headers, name).map_err(protocol_header)?)
}

fn body_io(error: io::Error) -> StableError {
    StableError {
        code: "REPLICA_REPAIR_HTTP_TRANSPORT".into(),
        message: if matches!(
            error.kind(),
            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
        ) {
            "repair generation manifest body timed out".into()
        } else {
            "repair generation manifest body read failed".into()
        },
        retryable: true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_contract_constants_are_stable() {
        assert_eq!(
            REPAIR_MANIFEST_PATH,
            "v1/replication/repair/generations/current"
        );
        assert!(REPAIR_MANIFEST_CONTENT_TYPE.ends_with("+json"));
        for header in [
            REPAIR_MANIFEST_BODY_DIGEST_HEADER,
            REPAIR_GENERATION_DIGEST_HEADER,
            REPAIR_RECEIVER_STATE_DIGEST_HEADER,
        ] {
            assert!(header.starts_with("x-cognivium-repair-"));
        }
        assert_eq!(
            crate::repair_protocol::tagged(&Digest::blake3(b"manifest")).len(),
            71
        );
    }
}
