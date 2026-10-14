use std::{
    convert::Infallible,
    future::{Future, Ready, pending, ready},
    io,
    net::SocketAddr,
    sync::Arc,
    task::{Context, Poll},
};

use axum::{
    extract::Request,
    response::Response,
    serve::{IncomingStream, Listener},
};
use cognivium_transport_tls::{ReloadableTls, TlsIncoming, TransportSession};
use cogniviumdb::api::HotRouter;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::server::TlsStream;
use tower::Service;

#[derive(Debug, Clone)]
struct TlsConnectionInfo {
    remote_address: SocketAddr,
    session: TransportSession,
}

#[derive(Debug)]
struct TlsListener {
    incoming: TlsIncoming,
}

impl Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = TlsConnectionInfo;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.incoming.next().await {
            Some(accepted) => {
                let (stream, remote_address, session) = accepted.into_parts();
                (
                    stream,
                    TlsConnectionInfo {
                        remote_address,
                        session,
                    },
                )
            }
            None => pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(TlsConnectionInfo {
            remote_address: self.incoming.local_address(),
            session: TransportSession::server_authenticated(0),
        })
    }
}

#[derive(Debug, Clone)]
struct MakeTlsService {
    router: HotRouter,
}

impl<'a> Service<IncomingStream<'a, TlsListener>> for MakeTlsService {
    type Response = TlsConnectionService;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, stream: IncomingStream<'a, TlsListener>) -> Self::Future {
        let connection = stream.remote_addr();
        let _remote_address = connection.remote_address;
        ready(Ok(TlsConnectionService {
            router: self.router.clone(),
            session: connection.session.clone(),
        }))
    }
}

#[derive(Debug, Clone)]
struct TlsConnectionService {
    router: HotRouter,
    session: TransportSession,
}

impl Service<Request> for TlsConnectionService {
    type Response = Response;
    type Error = Infallible;
    type Future = <HotRouter as Service<Request>>::Future;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.router.poll_ready(context)
    }

    fn call(&mut self, mut request: Request) -> Self::Future {
        request.extensions_mut().insert(self.session.clone());
        self.router.call(request)
    }
}

pub(super) async fn serve<F>(
    listener: TcpListener,
    router: HotRouter,
    controller: Arc<ReloadableTls>,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = TlsListener {
        incoming: TlsIncoming::new(listener, controller)?,
    };
    axum::serve(listener, MakeTlsService { router })
        .with_graceful_shutdown(shutdown)
        .await
}
