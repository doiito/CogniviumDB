use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{Client, ClientError, Endpoint, RequestOptions};

impl Client {
    pub async fn readiness<Response>(&self) -> Result<Response, ClientError>
    where
        Response: DeserializeOwned,
    {
        self.send_without_body(Endpoint::readiness()).await
    }

    pub async fn ingest<Request, Response>(
        &self,
        idempotency_key: impl Into<String>,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(Endpoint::ingest(), request, keyed(idempotency_key))
            .await
    }

    pub async fn graph_rag<Request, Response>(
        &self,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(Endpoint::graph_rag(), request, RequestOptions::default())
            .await
    }

    pub async fn query<Request, Response>(&self, request: &Request) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(Endpoint::query(), request, RequestOptions::default())
            .await
    }

    pub async fn query_page<Request, Response>(
        &self,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(Endpoint::query_page(), request, RequestOptions::default())
            .await
    }

    pub async fn verify_answer<Request, Response>(
        &self,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::verify_answer(),
            request,
            RequestOptions::default(),
        )
        .await
    }

    pub async fn upsert_resource<Request, Response>(
        &self,
        idempotency_key: impl Into<String>,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(Endpoint::upsert_resource(), request, keyed(idempotency_key))
            .await
    }

    pub async fn get_resource<Response>(
        &self,
        id: &str,
        snapshot_seq: Option<u64>,
    ) -> Result<Response, ClientError>
    where
        Response: DeserializeOwned,
    {
        self.send_without_body(Endpoint::get_resource(id, snapshot_seq)?)
            .await
    }

    pub async fn delete_resource<Request, Response>(
        &self,
        id: &str,
        idempotency_key: impl Into<String>,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::delete_resource(id)?,
            request,
            keyed(idempotency_key),
        )
        .await
    }

    pub async fn search_resources<Request, Response>(
        &self,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::search_resources(),
            request,
            RequestOptions::default(),
        )
        .await
    }

    pub async fn upsert_memory<Request, Response>(
        &self,
        idempotency_key: impl Into<String>,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(Endpoint::upsert_memory(), request, keyed(idempotency_key))
            .await
    }

    pub async fn list_memories<Response>(
        &self,
        agent_id: Option<&str>,
    ) -> Result<Response, ClientError>
    where
        Response: DeserializeOwned,
    {
        self.send_without_body(Endpoint::list_memories(agent_id)?)
            .await
    }

    pub async fn search_memories<Request, Response>(
        &self,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::search_memories(),
            request,
            RequestOptions::default(),
        )
        .await
    }

    pub async fn delete_memory<Request, Response>(
        &self,
        id: &str,
        idempotency_key: impl Into<String>,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::delete_memory(id)?,
            request,
            keyed(idempotency_key),
        )
        .await
    }

    pub async fn outbox<Response>(
        &self,
        consumer: Option<&str>,
        after_seq: Option<u64>,
        limit: Option<usize>,
    ) -> Result<Response, ClientError>
    where
        Response: DeserializeOwned,
    {
        self.send_without_body(Endpoint::outbox(consumer, after_seq, limit)?)
            .await
    }

    pub async fn record_memory_feedback<Request, Response>(
        &self,
        idempotency_key: impl Into<String>,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::record_memory_feedback(),
            request,
            keyed(idempotency_key),
        )
        .await
    }

    pub async fn record_reviewed_memory_feedback<Request, Response>(
        &self,
        idempotency_key: impl Into<String>,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::record_reviewed_memory_feedback(),
            request,
            keyed(idempotency_key),
        )
        .await
    }

    pub async fn search_memory_feedback<Request, Response>(
        &self,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::search_memory_feedback(),
            request,
            RequestOptions::default(),
        )
        .await
    }

    pub async fn get_memory_feedback<Response>(&self, id: &str) -> Result<Response, ClientError>
    where
        Response: DeserializeOwned,
    {
        self.send_without_body(Endpoint::get_memory_feedback(id)?)
            .await
    }

    pub async fn consolidate_memory<Request, Response>(
        &self,
        idempotency_key: impl Into<String>,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::consolidate_memory(),
            request,
            keyed(idempotency_key),
        )
        .await
    }

    pub async fn get_memory_consolidation<Response>(
        &self,
        id: &str,
    ) -> Result<Response, ClientError>
    where
        Response: DeserializeOwned,
    {
        self.send_without_body(Endpoint::get_memory_consolidation(id)?)
            .await
    }

    pub async fn reap_expired_memories<Request, Response>(
        &self,
        idempotency_key: &str,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::reap_expired_memories(),
            request,
            keyed(idempotency_key),
        )
        .await
    }

    pub async fn reap_retained_artifacts<Request, Response>(
        &self,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::reap_retained_artifacts(),
            request,
            RequestOptions::default(),
        )
        .await
    }

    pub async fn get_deletion_record<Response>(&self, id: &str) -> Result<Response, ClientError>
    where
        Response: DeserializeOwned,
    {
        self.send_without_body(Endpoint::get_deletion_record(id)?)
            .await
    }

    pub async fn establish_deletion_hold<Request, Response>(
        &self,
        id: &str,
        approval_bearer_token: impl Into<String>,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::establish_deletion_hold(id)?,
            request,
            approved(approval_bearer_token),
        )
        .await
    }

    pub async fn release_deletion_hold<Request, Response>(
        &self,
        id: &str,
        approval_bearer_token: impl Into<String>,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(
            Endpoint::release_deletion_hold(id)?,
            request,
            approved(approval_bearer_token),
        )
        .await
    }

    pub async fn ack_outbox<Request, Response>(
        &self,
        idempotency_key: impl Into<String>,
        request: &Request,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.send_json(Endpoint::ack_outbox(), request, keyed(idempotency_key))
            .await
    }

    async fn send_json<Request, Response>(
        &self,
        endpoint: Endpoint,
        request: &Request,
        options: RequestOptions,
    ) -> Result<Response, ClientError>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
    {
        self.execute(&endpoint, Some(request), options)
            .await?
            .json()
    }

    async fn send_without_body<Response>(&self, endpoint: Endpoint) -> Result<Response, ClientError>
    where
        Response: DeserializeOwned,
    {
        self.execute::<serde_json::Value>(&endpoint, None, RequestOptions::default())
            .await?
            .json()
    }
}

pub(crate) fn keyed(idempotency_key: impl Into<String>) -> RequestOptions {
    RequestOptions {
        idempotency_key: Some(idempotency_key.into()),
        timeout: None,
        approval_bearer_token: None,
    }
}

fn approved(approval_bearer_token: impl Into<String>) -> RequestOptions {
    RequestOptions {
        idempotency_key: None,
        timeout: None,
        approval_bearer_token: Some(approval_bearer_token.into()),
    }
}
