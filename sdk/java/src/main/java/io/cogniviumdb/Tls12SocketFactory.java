package io.cogniviumdb;

import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

final class Tls12SocketFactory extends SSLSocketFactory {
    private final SSLSocketFactory delegate;

    Tls12SocketFactory(SSLSocketFactory delegate) {
        this.delegate = delegate;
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
        List<String> enabled = new ArrayList<String>();
        for (String protocol : tls.getSupportedProtocols()) {
            if ("TLSv1.2".equals(protocol) || "TLSv1.3".equals(protocol)) {
                enabled.add(protocol);
            }
        }
        if (enabled.isEmpty()) {
            tls.close();
            throw new IOException("runtime does not support TLS 1.2 or newer");
        }
        tls.setEnabledProtocols(enabled.toArray(new String[enabled.size()]));
        return tls;
    }
}
