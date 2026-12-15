//! Single-attempt transport fixtures shared by Retention commands/inspection.
use cognivium_client::{
    Client, ClientConfig, ClientError, Transport, TransportFuture, TransportRequest,
    TransportResponse,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Debug)]
pub(crate) struct Recording {
    pub(crate) body: Vec<u8>,
    pub(crate) status: u16,
    pub(crate) requests: Mutex<Vec<TransportRequest>>,
}
impl Transport for Recording {
    fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
        self.requests.lock().unwrap().push(request);
        Box::pin(async move {
            Ok(TransportResponse::new(
                self.status,
                [
                    ("content-type".into(), "application/json".into()),
                    ("x-cognivium-protocol-version".into(), "1".into()),
                ],
                self.body.clone(),
            ))
        })
    }
}
pub(crate) fn client(body: Vec<u8>, status: u16, limit: usize) -> (Client, Arc<Recording>) {
    let recorded = Arc::new(Recording {
        body,
        status,
        requests: Mutex::new(Vec::new()),
    });
    let config = ClientConfig::builder("https://db.example", "secret-token")
        .request_timeout(Duration::from_secs(5))
        .max_response_bytes(limit)
        .build()
        .unwrap();
    (
        Client::with_transport(config, recorded.clone()).unwrap(),
        recorded,
    )
}

#[derive(Debug, Default)]
pub(crate) struct TimedOut {
    pub(crate) requests: Mutex<Vec<TransportRequest>>,
}
impl Transport for TimedOut {
    fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
        self.requests.lock().unwrap().push(request);
        Box::pin(async {
            Err(ClientError::Transport {
                kind: cognivium_client::TransportFailure::Timeout,
                message: "unknown commit outcome".into(),
            })
        })
    }
}
