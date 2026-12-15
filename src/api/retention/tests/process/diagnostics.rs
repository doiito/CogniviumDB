//! No raw response, URL, credential, arbitrary path or daemon log in panic output.
use cognivium_testkit::diagnostics::{
    ERROR_BODY_LIMIT, ErrorSummary, save_log_tail, summarize_error,
};

pub(super) fn operation(path: &str) -> &'static str {
    if path == "/v1/retention/generations" {
        "register"
    } else if path.ends_with("/build") {
        "build"
    } else if path.ends_with("/fail") {
        "fail"
    } else if path.ends_with("/activate") {
        "activate"
    } else if path.ends_with("/rollback") {
        "rollback"
    } else {
        "write"
    }
}

pub(super) async fn expected_error(
    response: Result<reqwest::Response, reqwest::Error>,
    expected: reqwest::StatusCode,
) -> String {
    let response = response.unwrap_or_else(|error| panic!("{}", transport(&error)));
    let status = response.status();
    let error = match checked_json(Ok(response), 2048).await {
        Err(error) => error,
        Ok(_) => panic!("expected an error response, received successful JSON"),
    };
    assert_eq!(status, expected, "{error}");
    error
}

pub(super) async fn json(
    response: Result<reqwest::Response, reqwest::Error>,
    operation: &'static str,
    maximum: usize,
) -> serde_json::Value {
    checked_json(response, maximum)
        .await
        .unwrap_or_else(|error| panic!("Retention HTTP {operation}: {error}"))
}

fn transport(error: &reqwest::Error) -> String {
    format!(
        "transport timeout={} connect={} body={}",
        error.is_timeout(),
        error.is_connect(),
        error.is_body()
    )
}

async fn checked_json(
    response: Result<reqwest::Response, reqwest::Error>,
    maximum: usize,
) -> Result<serde_json::Value, String> {
    checked_json_contract(response, maximum, true).await
}

pub(super) async fn ordinary_json(
    response: Result<reqwest::Response, reqwest::Error>,
    operation: &'static str,
    maximum: usize,
) -> serde_json::Value {
    checked_json_contract(response, maximum, false)
        .await
        .unwrap_or_else(|error| panic!("HTTP {operation}: {error}"))
}

async fn checked_json_contract(
    response: Result<reqwest::Response, reqwest::Error>,
    maximum: usize,
    retention_cache_contract: bool,
) -> Result<serde_json::Value, String> {
    let response = response.map_err(|error| transport(&error))?;
    let status = response.status();
    let length = response
        .headers()
        .get("content-length")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    if status != reqwest::StatusCode::OK {
        let summary = if length.is_some_and(|length| length > ERROR_BODY_LIMIT as u64) {
            format!("{:?}", ErrorSummary::Oversize)
        } else {
            match bounded_body(response, ERROR_BODY_LIMIT).await {
                Ok(body) => format!("{:?}", summarize_error(&body)),
                Err(error) => error,
            }
        };
        return Err(format!("status={} error={summary}", status.as_u16()));
    }
    if (retention_cache_contract
        && response
            .headers()
            .get("cache-control")
            .is_none_or(|value| value != "no-store"))
        || response
            .headers()
            .get(crate::api::PROTOCOL_VERSION_HEADER)
            .is_none_or(|value| value != "1")
    {
        return Err("successful response contract headers differ".into());
    }
    let length = length.ok_or("successful response length missing")?;
    if length > maximum as u64 {
        return Err("successful response exceeds byte limit".into());
    }
    let bytes = bounded_body(response, maximum).await?;
    if bytes.len() as u64 != length {
        return Err("successful response length differs".into());
    }
    serde_json::from_slice(&bytes).map_err(|_| "successful response JSON invalid".into())
}

// Keep only a bounded copy; reqwest's existing total client deadline continues
// through chunk reads. No new per-chunk timeout that resets the request clock.
async fn bounded_body(mut response: reqwest::Response, maximum: usize) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::with_capacity(maximum);
    while let Some(chunk) = response.chunk().await.map_err(|error| transport(&error))? {
        if chunk.len() > maximum - bytes.len() {
            return Err("body exceeds byte limit".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub(super) fn preserve_daemon_log(log: &std::fs::File) {
    let Some(directory) = std::env::var_os("COGNIVIUM_TEST_EVIDENCE_DIR") else {
        return;
    };
    match save_log_tail(log, std::path::Path::new(&directory)) {
        Ok(saved) => eprintln!(
            "private daemon evidence: {} bytes={} truncated={}",
            saved.path.display(),
            saved.bytes,
            saved.truncated
        ),
        Err(error) => eprintln!("daemon evidence unavailable: {:?}", error.kind()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn response(status: u16, body: &str, length: Option<usize>) -> reqwest::Response {
        let mut builder = axum::http::Response::builder()
            .status(status)
            .header("cache-control", "no-store")
            .header(crate::api::PROTOCOL_VERSION_HEADER, "1");
        if let Some(length) = length {
            builder = builder.header("content-length", length.to_string());
        }
        builder.body(body.to_owned()).unwrap().into()
    }

    #[tokio::test]
    async fn error_reader_keeps_code_status_and_trace_but_not_secret_fields() {
        let body = r#"{"code":"DEADLINE_EXCEEDED","retryable":false,"trace_id":"0199c006-23c2-7000-a001-0123456789ab","message":"SECRET","details":{"key":"SECRET"}}"#;
        let error = checked_json(Ok(response(408, body, Some(body.len()))), 2048)
            .await
            .unwrap_err();
        assert!(error.contains("status=408") && error.contains("DEADLINE_EXCEEDED"));
        assert!(error.contains("0199c006-23c2-7000-a001-0123456789ab"));
        assert!(!error.contains("SECRET"));
    }

    #[tokio::test]
    async fn error_reader_caps_declared_and_unadvertised_bodies_and_hides_malformed_content() {
        let large = "SECRET".repeat(1000);
        for length in [Some(large.len()), None] {
            let error = checked_json(Ok(response(503, &large, length)), 2048)
                .await
                .unwrap_err();
            assert!(error.contains("status=503"));
            assert!(!error.contains("SECRET"));
        }
        let error = checked_json(Ok(response(500, "SECRET", None)), 2048)
            .await
            .unwrap_err();
        assert!(error.contains("Invalid") && !error.contains("SECRET"));
    }

    #[tokio::test]
    async fn success_reader_preserves_original_length_cap_and_json_contract() {
        assert_eq!(
            checked_json(Ok(response(200, "{}", Some(2))), 2048)
                .await
                .unwrap(),
            serde_json::json!({})
        );
        for (body, length) in [
            ("{}", None),
            ("{}", Some(3)),
            ("SECRET", Some(6)),
            ("{}", Some(2049)),
        ] {
            let error = checked_json(Ok(response(200, body, length)), 2048)
                .await
                .unwrap_err();
            assert!(!error.contains("SECRET"));
        }
    }

    #[tokio::test]
    async fn ordinary_success_does_not_invent_cache_contract_or_relax_protocol_lengths_and_redaction()
     {
        fn public(status: u16, body: &str, length: Option<usize>) -> reqwest::Response {
            let mut response = response(status, body, length);
            response.headers_mut().remove("cache-control");
            response
        }
        assert!(
            checked_json(Ok(public(200, "{}", Some(2))), 2048)
                .await
                .is_err()
        );
        assert_eq!(
            checked_json_contract(Ok(public(200, "{}", Some(2))), 2048, false)
                .await
                .unwrap(),
            serde_json::json!({})
        );
        let mut wrong_version = public(200, "{}", Some(2));
        wrong_version
            .headers_mut()
            .remove(crate::api::PROTOCOL_VERSION_HEADER);
        assert!(
            checked_json_contract(Ok(wrong_version), 2048, false)
                .await
                .is_err()
        );
        for (body, length) in [
            ("{}", None),
            ("{}", Some(3)),
            ("SECRET", Some(6)),
            ("{}", Some(2049)),
        ] {
            let error = checked_json_contract(Ok(public(200, body, length)), 2048, false)
                .await
                .unwrap_err();
            assert!(!error.contains("SECRET"));
        }
        let error = checked_json_contract(Ok(public(503, "SECRET", Some(6))), 2048, false)
            .await
            .unwrap_err();
        assert!(error.contains("status=503") && !error.contains("SECRET"));
    }
}
