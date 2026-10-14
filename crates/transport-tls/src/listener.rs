use std::{net::SocketAddr, sync::Arc};

use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc},
    task::JoinHandle,
    time::timeout,
};
use tokio_rustls::{TlsAcceptor, server::TlsStream};

use crate::{ReloadableTls, TransportSession};

const HARD_MAXIMUM_HANDSHAKES: usize = 4_096;
const HARD_ACCEPTED_QUEUE: usize = 4_096;

#[derive(Debug)]
pub struct AcceptedTlsConnection {
    stream: TlsStream<TcpStream>,
    remote_address: SocketAddr,
    session: TransportSession,
}

impl AcceptedTlsConnection {
    #[must_use]
    pub fn into_parts(self) -> (TlsStream<TcpStream>, SocketAddr, TransportSession) {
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
        let task = tokio::spawn(async move {
            accept_loop(listener, sender, task_controller).await;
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
) {
    let global_permits = Arc::new(Semaphore::new(HARD_MAXIMUM_HANDSHAKES));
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
                    continue;
                };
                let Ok(global_permit) = global_permits.clone().try_acquire_owned() else {
                    controller.metric_sink().handshake_overloaded();
                    continue;
                };
                let Ok(snapshot_permit) = snapshot.snapshot().try_handshake_permit() else {
                    controller.metric_sink().handshake_overloaded();
                    continue;
                };
                let sender = sender.clone();
                let controller = controller.clone();
                tasks.spawn(async move {
                    let _global_permit = global_permit;
                    let _snapshot_permit = snapshot_permit;
                    run_handshake(stream, remote_address, snapshot, sender, controller).await;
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
) {
    let metrics = controller.metric_sink();
    metrics.handshake_started();
    let _active = ActiveHandshake(metrics);
    let _ = stream.set_nodelay(true);
    let acceptor = TlsAcceptor::from(snapshot.snapshot().server_config());
    let accepted = timeout(
        snapshot.snapshot().handshake().timeout(),
        acceptor.accept(stream),
    )
    .await;
    let stream = match accepted {
        Err(_) => {
            metrics.handshake_timed_out();
            return;
        }
        Ok(Err(_)) => {
            metrics.handshake_failed();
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
            metrics.identity_rejected();
            return;
        }
    };
    if !metrics.try_queue(snapshot.snapshot().handshake().accepted_queue()) {
        metrics.queue_rejected();
        return;
    }
    let connection = AcceptedTlsConnection {
        stream,
        remote_address,
        session,
    };
    match sender.try_send(connection) {
        Ok(()) => metrics.handshake_succeeded(),
        Err(_) => {
            metrics.dequeue();
            metrics.queue_rejected();
        }
    }
}

struct ActiveHandshake<'a>(&'a crate::snapshot::TransportMetrics);

impl Drop for ActiveHandshake<'_> {
    fn drop(&mut self) {
        self.0.handshake_finished();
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
        let config = TransportTlsConfig::from_json(
            format!(
                r#"{{
                    "format":"cognivium.transport-tls.v1",
                    "generation":1,
                    "mode":"server",
                    "certificateChainFile":"/run/tls/server.pem",
                    "privateKeyFile":"/run/tls/server.key",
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
        let (_, remote, session) = accepted.into_parts();
        assert_eq!(remote.ip(), address.ip());
        assert_eq!(session.generation(), 1);
        assert!(!session.is_mutual_tls());
        handshake.await.unwrap();
        tokio::task::yield_now().await;
        let metrics = fixture.controller.metrics();
        assert_eq!(metrics.tcp_accepted, 1);
        assert_eq!(metrics.handshake_started, 1);
        assert_eq!(metrics.handshake_succeeded, 1);
        assert_eq!(metrics.active_handshakes, 0);
        assert_eq!(metrics.queued_connections, 0);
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
    }
}
