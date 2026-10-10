use crate::{ClientError, Endpoint, HttpMethod, endpoint::BodyPolicy};

impl Endpoint {
    pub fn register_retention_generation() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/retention/generations",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn build_retention_generation(generation: u64) -> Result<Self, ClientError> {
        command(generation, "build")
    }

    pub fn fail_retention_generation(generation: u64) -> Result<Self, ClientError> {
        command(generation, "fail")
    }

    pub fn activate_retention_generation(generation: u64) -> Result<Self, ClientError> {
        command(generation, "activate")
    }

    pub fn rollback_retention_generation(generation: u64) -> Result<Self, ClientError> {
        command(generation, "rollback")
    }
}

fn command(generation: u64, action: &str) -> Result<Endpoint, ClientError> {
    if generation == 0 {
        return Err(ClientError::request("retention generation must be nonzero"));
    }
    Ok(Endpoint::fixed(
        HttpMethod::Post,
        format!("/v1/retention/generations/{generation}/{action}"),
        true,
        BodyPolicy::Required,
    ))
}
