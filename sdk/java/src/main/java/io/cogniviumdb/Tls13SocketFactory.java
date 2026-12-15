package io.cogniviumdb;

import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

final class Tls13SocketFactory extends SSLSocketFactory {
    private final SSLSocketFactory delegate;

    Tls13SocketFactory(SSLSocketFactory delegate) throws ClientException {
        this.delegate = delegate;
        Socket probe = null;
        try {
            probe = delegate.createSocket();
            if (!(probe instanceof SSLSocket) || !supportsTls13((SSLSocket) probe)) {
                throw new ClientException(ClientException.Kind.CONFIGURATION,
                        "runtime does not support TLS 1.3");
            }
        } catch (IOException error) {
            throw new ClientException(ClientException.Kind.CONFIGURATION,
                    "TLS runtime could not be inspected", error);
        } finally {
            if (probe != null) {
                try { probe.close(); } catch (IOException ignored) { /* best effort */ }
            }
        }
    }

    @Override
    public String[] getDefaultCipherSuites() {
        return delegate.getDefaultCipherSuites();
    }

    @Override
    public String[] getSupportedCipherSuites() {
        return delegate.getSupportedCipherSuites();
    }

    @Override
    public Socket createSocket(Socket socket, String host, int port, boolean autoClose) throws IOException {
        return secure(delegate.createSocket(socket, host, port, autoClose));
    }

    @Override
    public Socket createSocket(String host, int port) throws IOException {
        return secure(delegate.createSocket(host, port));
    }

    @Override
    public Socket createSocket(String host, int port, InetAddress localAddress, int localPort) throws IOException {
        return secure(delegate.createSocket(host, port, localAddress, localPort));
    }

    @Override
    public Socket createSocket(InetAddress host, int port) throws IOException {
        return secure(delegate.createSocket(host, port));
    }

    @Override
    public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort) throws IOException {
        return secure(delegate.createSocket(address, port, localAddress, localPort));
    }

    private static Socket secure(Socket socket) throws IOException {
        if (!(socket instanceof SSLSocket)) {
            socket.close();
            throw new IOException("TLS factory returned a non-TLS socket");
        }
        SSLSocket tls = (SSLSocket) socket;
        if (!supportsTls13(tls)) {
            tls.close();
            throw new IOException("runtime does not support TLS 1.3");
        }
        tls.setEnabledProtocols(new String[] {"TLSv1.3"});
        return tls;
    }

    private static boolean supportsTls13(SSLSocket socket) {
        for (String protocol : socket.getSupportedProtocols()) {
            if ("TLSv1.3".equals(protocol)) { return true; }
        }
        return false;
    }
}
