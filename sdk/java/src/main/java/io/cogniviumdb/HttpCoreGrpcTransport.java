package io.cogniviumdb;

import java.net.URI;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.net.ssl.SSLParameters;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.message.BasicHeader;
import org.apache.hc.core5.http.message.BasicHttpRequest;
import org.apache.hc.core5.http.nio.AsyncEntityProducer;
import org.apache.hc.core5.http.nio.support.BasicRequestProducer;
import org.apache.hc.core5.http.protocol.HttpCoreContext;
import org.apache.hc.core5.http.protocol.HttpProcessorBuilder;
import org.apache.hc.core5.http.protocol.RequestUserAgent;
import org.apache.hc.core5.http2.config.H2Config;
import org.apache.hc.core5.http2.impl.nio.bootstrap.H2MultiplexingRequester;
import org.apache.hc.core5.http2.impl.nio.bootstrap.H2MultiplexingRequesterBootstrap;
import org.apache.hc.core5.http2.protocol.H2RequestConformance;
import org.apache.hc.core5.http2.protocol.H2RequestConnControl;
import org.apache.hc.core5.http2.protocol.H2RequestContent;
import org.apache.hc.core5.http2.protocol.H2RequestTargetHost;
import org.apache.hc.core5.http2.protocol.H2ResponseConformance;
import org.apache.hc.core5.http2.ssl.H2ClientTlsStrategy;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.reactor.IOReactorConfig;
import org.apache.hc.core5.reactor.ssl.SSLSessionInitializer;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;

final class HttpCoreGrpcTransport implements GrpcTransport {
    private static final int MAXIMUM_RESPONSE_HEADER_BYTES = 32768;
    private static final int HTTP2_FRAME_BYTES = 16384;

    private final ClientConfig config;
    private final HttpHost target;
    private final H2MultiplexingRequester requester;
    private final AtomicBoolean closed = new AtomicBoolean();

    HttpCoreGrpcTransport(ClientConfig config, GrpcClientOptions options)
            throws ClientException {
        this.config = config;
        URI uri = config.baseUri();
        this.target = new HttpHost(uri.getScheme(), uri.getHost(), uri.getPort());
        try {
            IOReactorConfig reactor = IOReactorConfig.custom()
                    .setIoThreadCount(1)
                    .setSelectInterval(TimeValue.ofMilliseconds(100))
                    .setSoTimeout(Timeout.ofMilliseconds(config.requestTimeoutMillis()))
                    .setSoKeepAlive(true)
                    .setTcpNoDelay(true)
                    .build();
            H2Config h2 = H2Config.custom()
                    .setHeaderTableSize(4096)
                    .setPushEnabled(false)
                    .setMaxConcurrentStreams(options.getMaxConcurrentStreams())
                    .setInitialWindowSize(5)
                    .setMaxFrameSize(HTTP2_FRAME_BYTES)
                    .setMaxHeaderListSize(MAXIMUM_RESPONSE_HEADER_BYTES)
                    .setCompressionEnabled(true)
                    .setMaxContinuations(8)
                    .build();
            SSLSessionInitializer tls13 = (endpoint, engine) -> {
                SSLParameters parameters = engine.getSSLParameters();
                parameters.setProtocols(new String[] {"TLSv1.3"});
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                engine.setSSLParameters(parameters);
            };
            H2ClientTlsStrategy tlsStrategy = new H2ClientTlsStrategy(
                    config.tls().context(), tls13, null);
            requester = H2MultiplexingRequesterBootstrap.bootstrap()
                    .setIOReactorConfig(reactor)
                    .setH2Config(h2)
                    .setHttpProcessor(HttpProcessorBuilder.create()
                            .addAll(H2ResponseConformance.INSTANCE)
                            .addAll(
                                    H2RequestConformance.INSTANCE,
                                    H2RequestTargetHost.INSTANCE,
                                    H2RequestContent.INSTANCE,
                                    H2RequestConnControl.INSTANCE,
                                    new RequestUserAgent(config.userAgent()))
                            .build())
                    .setTlsStrategy(tlsStrategy)
                    .setStrictALPNHandshake(true)
                    .create();
            requester.setValidateAfterInactivity(TimeValue.ofSeconds(30));
            requester.start();
        } catch (RuntimeException error) {
            throw new ClientException(ClientException.Kind.CONFIGURATION,
                    "gRPC HTTP/2 transport could not be initialized", error);
        }
    }

    @Override
    public GrpcExchange execute(GrpcPreparedRequest prepared,
                                GrpcResponseConsumer consumer,
                                FutureCallback<Void> callback) throws ClientException {
        if (closed.get()) {
            throw new ClientException(ClientException.Kind.TRANSPORT,
                    "gRPC client is closed");
        }
        try {
            BasicHttpRequest request = new BasicHttpRequest("POST", target, GrpcCodec.METHOD);
            request.setHeader(new BasicHeader("authorization",
                    "Bearer " + config.bearerToken(), true));
            request.setHeader("te", "trailers");
            request.setHeader("grpc-encoding", "identity");
            request.setHeader("grpc-timeout", prepared.timeoutMillis() + "m");
            request.setHeader("user-agent", config.userAgent());
            if (!prepared.purpose().isEmpty()) {
                request.setHeader("x-cognivium-purpose", prepared.purpose());
            }
            if (!prepared.workspace().isEmpty()) {
                request.setHeader("x-cognivium-workspace", prepared.workspace());
            }
            AsyncEntityProducer entity = new GrpcRequestEntityProducer(prepared.frame());
            NonRepeatableRequestProducer producer =
                    new NonRepeatableRequestProducer(request, entity);
            Future<Void> future = requester.execute(target, producer, consumer,
                    Timeout.ofMilliseconds(config.connectTimeoutMillis()),
                    HttpCoreContext.create(), callback);
            return new FutureExchange(future);
        } catch (RuntimeException error) {
            throw new ClientException(ClientException.Kind.TRANSPORT,
                    "gRPC HTTP/2 transport failed", error);
        }
    }

    @Override
    public boolean close(GrpcTransportClose mode, int timeoutMillis) {
        if (!closed.compareAndSet(false, true)) { return true; }
        requester.close(CloseMode.IMMEDIATE);
        return true;
    }

    private static final class NonRepeatableRequestProducer extends BasicRequestProducer {
        NonRepeatableRequestProducer(BasicHttpRequest request, AsyncEntityProducer entity) {
            super(request, entity);
        }

        @Override
        public boolean isRepeatable() { return false; }
    }

    private static final class FutureExchange implements GrpcExchange {
        private final Future<Void> future;

        FutureExchange(Future<Void> future) { this.future = future; }

        @Override
        public void cancel() { future.cancel(true); }
    }
}
