use std::{sync::Arc, time::SystemTime};

use cognivium_client::ClientError;
use rmcp::model::{JsonObject, Tool, ToolAnnotations};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    CogniviumAdapter,
    approval::{
        ApprovalBroker, ApprovalError, ApprovalErrorKind, ApprovalOperation, ApprovalReference,
        ApprovalRequest, ApprovalRequestDigest, DELETION_HOLD_ESTABLISH_TOOL,
        DELETION_HOLD_RELEASE_TOOL, valid_deletion_id,
    },
    validation::request_object,
};

pub(crate) fn definitions() -> Vec<Tool> {
    vec![
        governance_tool(
            DELETION_HOLD_ESTABLISH_TOOL,
            "Establish a deletion hold using a separately provisioned private approval grant.",
            false,
        ),
        governance_tool(
            DELETION_HOLD_RELEASE_TOOL,
            "Release a deletion hold using a separately provisioned private approval grant.",
            true,
        ),
    ]
}

fn governance_tool(name: &'static str, description: &'static str, destructive: bool) -> Tool {
    Tool::new(name, description, input_schema())
        .with_raw_output_schema(Arc::new(
            json!({"type": ["object", "array"]})
                .as_object()
                .expect("static output schema is an object")
                .clone(),
        ))
        .with_annotations(
            ToolAnnotations::new()
                .read_only(false)
                .destructive(destructive)
                .idempotent(true)
                .open_world(false),
        )
}

fn input_schema() -> Arc<JsonObject> {
    Arc::new(
        json!({
            "type": "object",
            "properties": {
                "deletion_id": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": 4096
                },
                "request": {
                    "type": "object",
                    "description": "Exact deletion hold request bound by the private approval grant"
                },
                "approval_reference": {
                    "type": "string",
                    "pattern": "^cogap_[0-9a-f]{64}$",
                    "minLength": 70,
                    "maxLength": 70
                }
            },
            "required": ["deletion_id", "request", "approval_reference"],
            "additionalProperties": false
        })
        .as_object()
        .expect("static governance schema is an object")
        .clone(),
    )
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GovernanceArguments {
    deletion_id: String,
    request: Value,
    approval_reference: String,
}

#[derive(Debug)]
pub(crate) enum GovernanceDispatchError {
    Approval(ApprovalError),
    Client(ClientError),
}

impl From<ClientError> for GovernanceDispatchError {
    fn from(error: ClientError) -> Self {
        Self::Client(error)
    }
}

pub(crate) async fn dispatch(
    adapter: &CogniviumAdapter,
    broker: &ApprovalBroker,
    tool: &str,
    arguments: Value,
) -> Result<Value, GovernanceDispatchError> {
    let operation = ApprovalOperation::from_tool_name(tool).ok_or_else(invalid_request)?;
    let mut arguments: GovernanceArguments =
        serde_json::from_value(arguments).map_err(|_| invalid_request())?;
    if !valid_deletion_id(&arguments.deletion_id) {
        return Err(invalid_request());
    }
    arguments.request = request_object(arguments.request).map_err(|_| invalid_request())?;
    let reference =
        ApprovalReference::parse(&arguments.approval_reference).map_err(|_| invalid_request())?;
    let request_digest =
        ApprovalRequestDigest::for_value(&arguments.request).map_err(|_| invalid_request())?;
    let now_unix_seconds = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(|_| {
            GovernanceDispatchError::Approval(ApprovalError::new(ApprovalErrorKind::Unavailable))
        })?
        .as_secs();
    let approval = broker
        .resolve(&ApprovalRequest {
            operation,
            deletion_id: &arguments.deletion_id,
            request_digest,
            approval_reference: &reference,
            now_unix_seconds,
        })
        .map_err(GovernanceDispatchError::Approval)?;
    match operation {
        ApprovalOperation::DeletionHoldEstablish => {
            adapter
                .establish_deletion_hold(&arguments.deletion_id, &approval, &arguments.request)
                .await
        }
        ApprovalOperation::DeletionHoldRelease => {
            adapter
                .release_deletion_hold(&arguments.deletion_id, &approval, &arguments.request)
                .await
        }
    }
    .map_err(GovernanceDispatchError::Client)
}

fn invalid_request() -> GovernanceDispatchError {
    GovernanceDispatchError::Approval(ApprovalError::new(ApprovalErrorKind::InvalidRequest))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schemas_are_closed_and_never_accept_credentials_or_routing_authority() {
        let forbidden = [
            "token",
            "authorization",
            "header",
            "path",
            "url",
            "tenant",
            "subject",
            "issuer",
            "provider",
        ];
        for tool in definitions() {
            assert_eq!(tool.input_schema["additionalProperties"], false);
            let properties = tool.input_schema["properties"].as_object().unwrap();
            assert_eq!(properties.len(), 3);
            for field in forbidden {
                assert!(
                    !properties.contains_key(field),
                    "{} accepted {field}",
                    tool.name
                );
            }
            let annotations = tool.annotations.as_ref().unwrap();
            assert_eq!(annotations.read_only_hint, Some(false));
            assert_eq!(annotations.idempotent_hint, Some(true));
            assert_eq!(annotations.open_world_hint, Some(false));
            assert_eq!(
                annotations.destructive_hint,
                Some(tool.name == DELETION_HOLD_RELEASE_TOOL)
            );
        }
    }
}
