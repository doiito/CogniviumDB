use std::{net::SocketAddr, sync::Arc};

use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::JoinHandle,
    time::timeout,
};
use tokio_rustls::TlsAcceptor;

use crate::admission::{AdmissionFailure, ConnectionAdmission, ListenerAdmission};
use crate::{GovernedTlsConnection, ReloadableTls, TransportSession};

const HARD_ACCEPTED_QUEUE: usize = 4_096;

#[derive(Debug)]
pub struct AcceptedTlsConnection {
    stream: GovernedTlsConnection,
    remote_address: SocketAddr,
    session: TransportSession,
}

impl AcceptedTlsConnection {
    #[must_use]
    pub fn into_parts(self) -> (GovernedTlsConnection, SocketAddr, TransportSession) {
        (self.stream, self.remote_address, self.session)
    }
}

#[derive(Debug)]
pub struct TlsIncoming {
    receiver: mpsc::Receiver<AcceptedTlsConnection>,
    task: JoinHandle<()>,
    local_address: SocketAddr,
    controller: Arc<ReloadableTls>,
}

impl TlsIncoming {
    pub fn new(listener: TcpListener, controller: Arc<ReloadableTls>) -> std::io::Result<Self> {
        let local_address = listener.local_addr()?;
        let (sender, receiver) = mpsc::channel(HARD_ACCEPTED_QUEUE);
        let task_controller = controller.clone();
        let connection_capacity = crate::process_limit::connection_capacity()
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        let admission = ListenerAdmission::new(connection_capacity);
        let task = tokio::spawn(async move {
            accept_loop(listener, sender, task_controller, admission).await;
        });
        Ok(Self {
            receiver,
            task,
            local_address,
            controller,
        })
    }

    #[must_use]
    pub const fn local_address(&self) -> SocketAddr {
        self.local_address
    }

    pub async fn next(&mut self) -> Option<AcceptedTlsConnection> {
        let connection = self.receiver.recv().await;
        if connection.is_some() {
            self.controller.metric_sink().dequeue();
        }
        connection
    }
}

impl Drop for TlsIncoming {
    fn drop(&mut self) {
        self.receiver.close();
        for _ in 0..self.receiver.len() {
            self.controller.metric_sink().dequeue();
        }
        self.task.abort();
    }
}

async fn accept_loop(
    listener: TcpListener,
    sender: mpsc::Sender<AcceptedTlsConnection>,
    controller: Arc<ReloadableTls>,
    admission: ListenerAdmission,
) {
    let mut tasks = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            biased;
            joined = tasks.join_next(), if !tasks.is_empty() => {
                let _ = joined;
            }
            accepted = listener.accept() => {
                let Ok((stream, remote_address)) = accepted else {
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    continue;
                };
                controller.metric_sink().tcp_accepted();
                let Ok(snapshot) = controller.lease() else {
                    controller.metric_sink().connection_unavailable();
                    continue;
                };
                let connection = match admission.try_admit(
                    controller.clone(),
                    snapshot.snapshot(),
                    remote_address.ip(),
                ) {
                    Ok(connection) => connection,
                    Err(AdmissionFailure::Overloaded) => {
                        controller.metric_sink().connection_overloaded();
                        continue;
                    }
                    Err(AdmissionFailure::PerPeer) => {
                        controller.metric_sink().connection_per_peer_rejected();
                        continue;
                    }
                };
                let Ok(snapshot_permit) = snapshot.snapshot().try_handshake_permit() else {
                    controller.metric_sink().handshake_overloaded();
                    continue;
                };
                let sender = sender.clone();
                let controller = controller.clone();
                tasks.spawn(async move {
                    let _snapshot_permit = snapshot_permit;
                    run_handshake(
                        stream,
                        remote_address,
                        snapshot,
                        sender,
                        controller,
                        connection,
                    )
                    .await;
                });
            }
        }
    }
}

async fn run_handshake(
    stream: TcpStream,
    remote_address: SocketAddr,
    snapshot: crate::TransportSnapshotLease,
    sender: mpsc::Sender<AcceptedTlsConnection>,
    controller: Arc<ReloadableTls>,
    connection: ConnectionAdmission,
) {
    let metrics = controller.metric_sink();
    let mut active = ActiveHandshake::new(metrics);
    let _ = stream.set_nodelay(true);
    let acceptor = TlsAcceptor::from(snapshot.snapshot().server_config());
    let accepted = timeout(
        snapshot.snapshot().handshake().timeout(),
        acceptor.accept(stream),
    )
    .await;
    let stream = match accepted {
        Err(_) => {
            active.complete(HandshakeOutcome::TimedOut);
            return;
        }
        Ok(Err(_)) => {
            active.complete(HandshakeOutcome::Failed);
            return;
        }
        Ok(Ok(stream)) => stream,
    };
    let session = match snapshot
        .snapshot()
        .session(stream.get_ref().1.peer_certificates())
    {
        Ok(session) => session,
        Err(_) => {
            active.complete(HandshakeOutcome::IdentityRejected);
            return;
        }
    };
    if !metrics.try_queue(snapshot.snapshot().handshake().accepted_queue()) {
        active.complete(HandshakeOutcome::QueueRejected);
        return;
    }
    let connection = AcceptedTlsConnection {
        stream: GovernedTlsConnection::new(stream, connection),
        remote_address,
        session,
    };
    match sender.try_send(connection) {
        Ok(()) => active.complete(HandshakeOutcome::Succeeded),
        Err(_) => {
            metrics.dequeue();
            active.complete(HandshakeOutcome::QueueRejected);
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum HandshakeOutcome {
    Succeeded,
    Failed,
    TimedOut,
    IdentityRejected,
    QueueRejected,
}

struct ActiveHandshake<'a> {
    metrics: &'a crate::snapshot::TransportMetrics,
    completed: bool,
}

impl<'a> ActiveHandshake<'a> {
    fn new(metrics: &'a crate::snapshot::TransportMetrics) -> Self {
        metrics.handshake_started();
        Self {
            metrics,
            completed: false,
        }
    }

    fn complete(&mut self, outcome: HandshakeOutcome) {
        if self.completed {
            self.metrics.contract_failure();
            return;
        }
        match outcome {
            HandshakeOutcome::Succeeded => self.metrics.handshake_succeeded(),
            HandshakeOutcome::Failed => self.metrics.handshake_failed(),
            HandshakeOutcome::TimedOut => self.metrics.handshake_timed_out(),
            HandshakeOutcome::IdentityRejected => self.metrics.identity_rejected(),
            HandshakeOutcome::QueueRejected => self.metrics.queue_rejected(),
        }
        self.completed = true;
    }
}

impl Drop for ActiveHandshake<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.metrics.handshake_cancelled();
        }
        self.metrics.handshake_finished();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rcgen::{CertifiedKey, generate_simple_self_signed};
    use tokio_rustls::TlsConnector;
    use tokio_rustls::rustls::pki_types::ServerName;
    use tokio_rustls::rustls::{ClientConfig, RootCertStore};

    use super::*;
    use crate::{TlsMaterial, TransportSnapshot, TransportTlsConfig};

    struct Fixture {
        controller: Arc<ReloadableTls>,
        client: Arc<ClientConfig>,
    }

    fn fixture(handshake: &str) -> Fixture {
        fixture_with_connections(handshake, r#"{"maximumConcurrent":512,"maximumPerIp":128}"#)
    }

    fn fixture_with_connections(handshake: &str, connections: &str) -> Fixture {
        let config = TransportTlsConfig::from_json(
            format!(
                r#"{{
                    "format":"cognivium.transport-tls.v1",
                    "generation":1,
                    "mode":"server",
                    "certificateChainFile":"/run/tls/server.pem",
                    "privateKeyFile":"/run/tls/server.key",
                    "connections":{connections},
                    "handshake":{handshake}
                }}"#
            )
            .as_bytes(),
            |_| true,
        )
        .unwrap();
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let certificate = cert.pem();
        let key = key_pair.serialize_pem();
        let snapshot = TransportSnapshot::build(
            &config,
            TlsMaterial {
                certificate_chain_pem: certificate.as_bytes(),
                private_key_pem: key.as_bytes(),
                client_ca_pem: None,
                client_crl_pem: None,
            },
            [1; 32],
        )
        .unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(cert.der().clone()).unwrap();
        let mut client =
            ClientConfig::builder_with_protocol_versions(&[&tokio_rustls::rustls::version::TLS13])
                .with_root_certificates(roots)
                .with_no_client_auth();
        client.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Fixture {
            controller: Arc::new(ReloadableTls::new(snapshot)),
            client: Arc::new(client),
        }
    }

    #[tokio::test]
    async fn real_tls13_connection_carries_generation_and_balances_metrics() {
        let fixture = fixture(r#"{"timeoutMillis":1000,"maximumConcurrent":2,"acceptedQueue":2}"#);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut incoming = TlsIncoming::new(listener, fixture.controller.clone()).unwrap();
        let client = TcpStream::connect(address).await.unwrap();
        let connector = TlsConnector::from(fixture.client);
        let handshake = tokio::spawn(async move {
            connector
                .connect(
                    ServerName::try_from("localhost").unwrap().to_owned(),
                    client,
                )
                .await
                .unwrap()
        });
        let accepted = timeout(Duration::from_secs(2), incoming.next())
            .await
            .unwrap()
            .unwrap();
        let (server_stream, remote, session) = accepted.into_parts();
        assert_eq!(remote.ip(), address.ip());
        assert_eq!(session.generation(), 1);
        assert!(!session.is_mutual_tls());
        handshake.await.unwrap();
        tokio::task::yield_now().await;
        let mut metrics = fixture.controller.metrics();
        assert_eq!(metrics.tcp_accepted, 1);
        assert_eq!(metrics.connections_admitted, 1);
        assert_eq!(metrics.connections_closed, 0);
        assert_eq!(metrics.active_connections, 1);
        assert_eq!(metrics.active_peers, 1);
        assert_eq!(metrics.handshake_started, 1);
        assert_eq!(metrics.handshake_succeeded, 1);
        assert_eq!(metrics.active_handshakes, 0);
        assert_eq!(metrics.queued_connections, 0);
        drop(server_stream);
        tokio::task::yield_now().await;
        metrics = fixture.controller.metrics();
        assert_eq!(metrics.connections_closed, 1);
        assert_eq!(metrics.active_connections, 0);
        assert_eq!(metrics.active_peers, 0);
        assert_eq!(metrics.metric_contract_failures, 0);
    }

    #[tokio::test]
    async fn stalled_handshake_times_out_and_second_connection_is_rejected() {
        let fixture = fixture(r#"{"timeoutMillis":100,"maximumConcurrent":1,"acceptedQueue":1}"#);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let _incoming = TlsIncoming::new(listener, fixture.controller.clone()).unwrap();
        let _first = TcpStream::connect(address).await.unwrap();
        for _ in 0..50 {
            if fixture.controller.metrics().active_handshakes == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(fixture.controller.metrics().active_handshakes, 1);
        let _second = TcpStream::connect(address).await.unwrap();
        for _ in 0..50 {
            if fixture.controller.metrics().handshake_overloaded == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(fixture.controller.metrics().handshake_overloaded, 1);
        tokio::time::sleep(Duration::from_millis(120)).await;
        let metrics = fixture.controller.metrics();
        assert_eq!(metrics.handshake_timed_out, 1);
        assert_eq!(metrics.active_handshakes, 0);
        assert_eq!(metrics.connections_admitted, 2);
        assert_eq!(metrics.connections_closed, 2);
        assert_eq!(metrics.active_connections, 0);
        assert_eq!(metrics.metric_contract_failures, 0);
    }

    #[tokio::test]
    async fn per_peer_limit_rejects_before_handshake_and_recovers() {
        let fixture = fixture_with_connections(
            r#"{"timeoutMillis":1000,"maximumConcurrent":1,"acceptedQueue":1}"#,
            r#"{"maximumConcurrent":2,"maximumPerIp":1}"#,
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let _incoming = TlsIncoming::new(listener, fixture.controller.clone()).unwrap();
        let first = TcpStream::connect(address).await.unwrap();
        for _ in 0..50 {
            if fixture.controller.metrics().active_connections == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let _second = TcpStream::connect(address).await.unwrap();
        for _ in 0..50 {
            if fixture.controller.metrics().connections_per_peer_rejected == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let metrics = fixture.controller.metrics();
        assert_eq!(metrics.tcp_accepted, 2);
        assert_eq!(metrics.connections_admitted, 1);
        assert_eq!(metrics.connections_per_peer_rejected, 1);
        assert_eq!(metrics.handshake_started, 1);
        drop(first);
        for _ in 0..50 {
            if fixture.controller.metrics().active_connections == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(fixture.controller.metrics().active_connections, 0);

        let _third = TcpStream::connect(address).await.unwrap();
        for _ in 0..50 {
            if fixture.controller.metrics().connections_admitted == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(fixture.controller.metrics().connections_admitted, 2);
    }

    #[tokio::test]
    async fn listener_shutdown_classifies_cancelled_handshake_and_releases_admission() {
        let fixture = fixture(r#"{"timeoutMillis":1000,"maximumConcurrent":1,"acceptedQueue":1}"#);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let incoming = TlsIncoming::new(listener, fixture.controller.clone()).unwrap();
        let _client = TcpStream::connect(address).await.unwrap();
        for _ in 0..50 {
            if fixture.controller.metrics().active_handshakes == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(incoming);
        for _ in 0..50 {
            if fixture.controller.metrics().active_connections == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let metrics = fixture.controller.metrics();
        assert_eq!(metrics.handshake_cancelled, 1);
        assert_eq!(metrics.active_handshakes, 0);
        assert_eq!(metrics.connections_admitted, 1);
        assert_eq!(metrics.connections_closed, 1);
        assert_eq!(metrics.active_connections, 0);
        assert_eq!(metrics.active_peers, 0);
        assert_eq!(metrics.metric_contract_failures, 0);
    }

    #[tokio::test]
    async fn connection_capacity_and_unavailable_snapshot_classify_each_accept_once() {
        let fixture = fixture_with_connections(
            r#"{"timeoutMillis":1000,"maximumConcurrent":1,"acceptedQueue":1}"#,
            r#"{"maximumConcurrent":1,"maximumPerIp":1}"#,
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let _incoming = TlsIncoming::new(listener, fixture.controller.clone()).unwrap();
        let first = TcpStream::connect(address).await.unwrap();
        for _ in 0..50 {
            if fixture.controller.metrics().active_connections == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let _second = TcpStream::connect(address).await.unwrap();
        for _ in 0..50 {
            if fixture.controller.metrics().connections_overloaded == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(fixture.controller.mark_unavailable());
        let _third = TcpStream::connect(address).await.unwrap();
        for _ in 0..50 {
            if fixture.controller.metrics().connections_unavailable == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(first);
        for _ in 0..50 {
            if fixture.controller.metrics().active_connections == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let metrics = fixture.controller.metrics();
        assert_eq!(metrics.tcp_accepted, 3);
        assert_eq!(metrics.connections_admitted, 1);
        assert_eq!(metrics.connections_closed, 1);
        assert_eq!(metrics.connections_overloaded, 1);
        assert_eq!(metrics.connections_unavailable, 1);
        assert_eq!(metrics.active_connections, 0);
        assert_eq!(metrics.metric_contract_failures, 0);
    }
}
