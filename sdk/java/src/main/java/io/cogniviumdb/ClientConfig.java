package io.cogniviumdb;

import java.net.URI;
import java.net.URISyntaxException;

public final class ClientConfig {
    static final int MAX_MESSAGE_BYTES = 256 * 1024 * 1024;
    static final int MAX_TIMEOUT_MILLIS = 5 * 60 * 1000;

    private final URI baseUri;
    private final String bearerToken;
    private final int connectTimeoutMillis;
    private final int requestTimeoutMillis;
    private final int maxRequestBytes;
    private final int maxResponseBytes;
    private final String userAgent;
    private final ClientTls.Material tls;

    private ClientConfig(Builder builder, URI baseUri, ClientTls.Material tls) {
        this.baseUri = baseUri;
        this.bearerToken = builder.bearerToken;
        this.connectTimeoutMillis = builder.connectTimeoutMillis;
        this.requestTimeoutMillis = builder.requestTimeoutMillis;
        this.maxRequestBytes = builder.maxRequestBytes;
        this.maxResponseBytes = builder.maxResponseBytes;
        this.userAgent = builder.userAgent;
        this.tls = tls;
    }

    public static Builder builder(String baseUrl, String bearerToken) {
        return new Builder(baseUrl, bearerToken);
    }

    URI baseUri() {
        return baseUri;
    }

    String bearerToken() {
        return bearerToken;
    }

    int connectTimeoutMillis() {
        return connectTimeoutMillis;
    }

    int requestTimeoutMillis() {
        return requestTimeoutMillis;
    }

    int maxRequestBytes() {
        return maxRequestBytes;
    }

    int maxResponseBytes() {
        return maxResponseBytes;
    }

    String userAgent() {
        return userAgent;
    }

    ClientTls.Material tls() { return tls; }

    @Override
    public String toString() {
        return "ClientConfig{baseUri=" + baseUri + ", bearerToken=[REDACTED], connectTimeoutMillis="
                + connectTimeoutMillis + ", requestTimeoutMillis=" + requestTimeoutMillis
                + ", maxRequestBytes=" + maxRequestBytes + ", maxResponseBytes=" + maxResponseBytes
                + ", tlsConfigured=" + tls.configured() + '}';
    }

    public static final class Builder {
        private final String baseUrl;
        private final String bearerToken;
        private int connectTimeoutMillis = 5000;
        private int requestTimeoutMillis = 30000;
        private int maxRequestBytes = 16 * 1024 * 1024;
        private int maxResponseBytes = 16 * 1024 * 1024;
        private String userAgent = "cognivium-java/0.1.0";
        private boolean allowInsecureLoopback;
        private String serverCAFile;
        private String clientCertificateFile;
        private String clientPrivateKeyFile;
        private String serverName;

        private Builder(String baseUrl, String bearerToken) {
            this.baseUrl = baseUrl;
            this.bearerToken = bearerToken;
        }

        public Builder connectTimeoutMillis(int value) {
            this.connectTimeoutMillis = value;
            return this;
        }

        public Builder requestTimeoutMillis(int value) {
            this.requestTimeoutMillis = value;
            return this;
        }

        public Builder maxRequestBytes(int value) {
            this.maxRequestBytes = value;
            return this;
        }

        public Builder maxResponseBytes(int value) {
            this.maxResponseBytes = value;
            return this;
        }

        public Builder userAgent(String value) {
            this.userAgent = value;
            return this;
        }

        public Builder allowInsecureLoopback(boolean value) {
            this.allowInsecureLoopback = value;
            return this;
        }

        public Builder serverCAFile(String value) {
            this.serverCAFile = value;
            return this;
        }

        public Builder clientCertificateFile(String value) {
            this.clientCertificateFile = value;
            return this;
        }

        public Builder clientPrivateKeyFile(String value) {
            this.clientPrivateKeyFile = value;
            return this;
        }

        public Builder serverName(String value) {
            this.serverName = value;
            return this;
        }

        public ClientConfig build() throws ClientException {
            URI uri;
            try {
                uri = new URI(baseUrl);
            } catch (URISyntaxException | NullPointerException error) {
                throw new ClientException(ClientException.Kind.CONFIGURATION, "invalid base URL", error);
            }
            if (!uri.isAbsolute() || uri.getHost() == null) {
                throw configuration("base URL must be an absolute origin");
            }
            if (uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null
                    || !(uri.getPath().isEmpty() || "/".equals(uri.getPath()))) {
                throw configuration("base URL must not contain user-info, path, query or fragment");
            }
            boolean secure = "https".equalsIgnoreCase(uri.getScheme());
            boolean insecureLoopback = "http".equalsIgnoreCase(uri.getScheme())
                    && allowInsecureLoopback && isLoopbackLiteral(uri.getHost());
            if (!secure && !insecureLoopback) {
                throw configuration("HTTPS is required unless insecure loopback is explicitly enabled");
            }
            if (connectTimeoutMillis <= 0 || connectTimeoutMillis > MAX_TIMEOUT_MILLIS
                    || requestTimeoutMillis <= 0 || requestTimeoutMillis > MAX_TIMEOUT_MILLIS) {
                throw configuration("timeouts must be within 1..=300000 milliseconds");
            }
            if (maxRequestBytes <= 0 || maxRequestBytes > MAX_MESSAGE_BYTES
                    || maxResponseBytes <= 0 || maxResponseBytes > MAX_MESSAGE_BYTES) {
                throw configuration("message limits must be within 1..=268435456 bytes");
            }
            if (!BearerCredentials.valid(bearerToken)) {
                throw configuration("bearer token must be 8..=16384 bytes from the portable credential alphabet");
            }
            if (userAgent == null || userAgent.isEmpty() || userAgent.length() > 256
                    || containsControl(userAgent) || !isAscii(userAgent)) {
                throw configuration("user agent must be 1..=256 printable ASCII bytes");
            }
            ClientTls.Material tls = ClientTls.build(uri, serverCAFile, clientCertificateFile,
                    clientPrivateKeyFile, serverName);
            return new ClientConfig(this, uri, tls);
        }

        private static boolean isLoopbackLiteral(String host) {
            return "localhost".equalsIgnoreCase(host) || "127.0.0.1".equals(host) || "[::1]".equals(host) || "::1".equals(host);
        }

        private static boolean containsControl(String value) {
            for (int index = 0; index < value.length(); index++) {
                char current = value.charAt(index);
                if (current < 0x20 || current == 0x7f) {
                    return true;
                }
            }
            return false;
        }

        private static boolean isAscii(String value) {
            for (int index = 0; index < value.length(); index++) {
                if (value.charAt(index) > 0x7f) {
                    return false;
                }
            }
            return true;
        }

        private static ClientException configuration(String message) {
            return new ClientException(ClientException.Kind.CONFIGURATION, message);
        }
    }
}
