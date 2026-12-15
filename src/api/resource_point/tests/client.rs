use super::*;
use cognivium_client::{
    Client, ClientConfig, Endpoint, HttpMethod, RequestOptions, Transport, TransportFuture,
    TransportRequest, TransportResponse,
};

#[derive(Debug)]
struct RouterTransport(axum::Router);
impl Transport for RouterTransport {
    fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
        Box::pin(async move {
            assert_eq!(request.method, HttpMethod::Get);
            let mut builder = Request::builder().uri(&request.url);
            for header in request.headers {
                builder = builder.header(header.name(), header.value());
            }
            // Explicit fixture context supplied by this caller transport. This
            // validates the existing SDK path/decoder, not full SDK context migration.
            let request = builder
                .header(PURPOSE_HEADER, "research")
                .header(WORKSPACE_HEADER, "space-a")
                .body(Body::empty())
                .unwrap();
            let response = self.0.clone().oneshot(request).await.unwrap();
            let status = response.status().as_u16();
            let headers = response
                .headers()
                .iter()
                .map(|(k, v)| (k.as_str().to_owned(), v.to_str().unwrap().to_owned()))
                .collect::<Vec<_>>();
            let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
                .await
                .unwrap();
            Ok(TransportResponse::new(status, headers, bytes.to_vec()))
        })
    }
}
#[tokio::test]
async fn existing_rust_client_endpoint_and_decoder_consume_actual_guarded_router_json() {
    let f = fixture();
    let config = ClientConfig::builder("https://fixture.example", "http-reader-key")
        .build()
        .unwrap();
    let client = Client::with_transport(config, Arc::new(RouterTransport(app(&f)))).unwrap();
    let response = client
        .execute::<serde_json::Value>(
            &Endpoint::get_resource("chunk", None).unwrap(),
            None,
            RequestOptions::default(),
        )
        .await
        .unwrap();
    let resource: ResourceObject = response.json().unwrap();
    assert_eq!(resource.id, "chunk");
    assert_eq!(resource.tenant_id, "tenant-a");
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}
