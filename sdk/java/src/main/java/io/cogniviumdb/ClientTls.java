package io.cogniviumdb;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

final class ClientTls {
    private static final int MAXIMUM_CA_BYTES = 4 * 1024 * 1024;
    private static final int MAXIMUM_CERTIFICATE_BYTES = 1024 * 1024;
    private static final int MAXIMUM_PRIVATE_KEY_BYTES = 64 * 1024;
    private static final int MAXIMUM_CA_CERTIFICATES = 256;
    private static final int MAXIMUM_CERTIFICATE_CHAIN = 16;
    private static final Pattern PEM = Pattern.compile(
            "-----BEGIN ([A-Z0-9 ]+)-----([\\s\\S]*?)-----END \\1-----");

    private ClientTls() {}

    static Material build(java.net.URI baseUri, String serverCAFile, String clientCertificateFile,
                          String clientPrivateKeyFile, String serverName) throws ClientException {
        boolean configured = serverCAFile != null || clientCertificateFile != null
                || clientPrivateKeyFile != null || serverName != null;
        if (configured && !"https".equalsIgnoreCase(baseUri.getScheme())) {
            throw configuration("TLS material is only valid for an HTTPS base URL");
        }
        if (configured && serverName == null) {
            throw configuration("server name is required when TLS material is configured");
        }
        if ((clientCertificateFile == null) != (clientPrivateKeyFile == null)) {
            throw configuration("client certificate and private key must be configured together");
        }
        String canonicalName = configured ? canonicalServerName(serverName, baseUri.getHost()) : null;
        try {
            TrustManagerFactory trust = TrustManagerFactory.getInstance(
                    TrustManagerFactory.getDefaultAlgorithm());
            if (serverCAFile == null) {
                trust.init((KeyStore) null);
            } else {
                List<byte[]> roots = readPem(serverCAFile, "server CA bundle", MAXIMUM_CA_BYTES,
                        "CERTIFICATE", MAXIMUM_CA_CERTIFICATES);
                KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
                store.load(null, null);
                CertificateFactory certificates = CertificateFactory.getInstance("X.509");
                for (int index = 0; index < roots.size(); index++) {
                    Certificate root = certificates.generateCertificate(
                            new ByteArrayInputStream(roots.get(index)));
                    store.setCertificateEntry("root-" + index, root);
                }
                trust.init(store);
            }

            KeyManagerFactory keys = null;
            if (clientCertificateFile != null) {
                List<byte[]> chainBytes = readPem(clientCertificateFile, "client certificate chain",
                        MAXIMUM_CERTIFICATE_BYTES, "CERTIFICATE", MAXIMUM_CERTIFICATE_CHAIN);
                List<byte[]> keyBlocks = readPem(clientPrivateKeyFile, "client private key",
                        MAXIMUM_PRIVATE_KEY_BYTES, "PRIVATE KEY", 1);
                byte[] keyBytes = keyBlocks.get(0);
                char[] password = new char[0];
                try {
                    CertificateFactory factory = CertificateFactory.getInstance("X.509");
                    X509Certificate[] chain = new X509Certificate[chainBytes.size()];
                    for (int index = 0; index < chain.length; index++) {
                        chain[index] = (X509Certificate) factory.generateCertificate(
                                new ByteArrayInputStream(chainBytes.get(index)));
                    }
                    String algorithm = chain[0].getPublicKey().getAlgorithm();
                    if (!("RSA".equals(algorithm) || "EC".equals(algorithm))) {
                        throw configuration("client private key algorithm is unsupported");
                    }
                    PrivateKey privateKey = KeyFactory.getInstance(algorithm)
                            .generatePrivate(new PKCS8EncodedKeySpec(keyBytes));
                    verifyPair(privateKey, chain[0], algorithm);
                    KeyStore identities = KeyStore.getInstance(KeyStore.getDefaultType());
                    identities.load(null, null);
                    identities.setKeyEntry("client", privateKey, password, chain);
                    keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                    keys.init(identities, password);
                } finally {
                    Arrays.fill(keyBytes, (byte) 0);
                    Arrays.fill(password, '\0');
                }
            }
            SSLContext context = SSLContext.getInstance("TLSv1.3");
            context.init(keys == null ? null : keys.getKeyManagers(), trust.getTrustManagers(),
                    new SecureRandom());
            return new Material(context, new Tls13SocketFactory(context.getSocketFactory()),
                    configured, serverCAFile != null, clientCertificateFile != null,
                    canonicalName);
        } catch (ClientException error) {
            throw error;
        } catch (GeneralSecurityException | IOException error) {
            throw new ClientException(ClientException.Kind.CONFIGURATION,
                    "TLS certificate material is invalid", error);
        }
    }

    private static void verifyPair(PrivateKey key, X509Certificate certificate, String algorithm)
            throws GeneralSecurityException, ClientException {
        String signatureAlgorithm = "RSA".equals(algorithm) ? "SHA256withRSA" : "SHA256withECDSA";
        byte[] challenge = "cognivium-client-key-match-v1".getBytes(StandardCharsets.US_ASCII);
        Signature signature = Signature.getInstance(signatureAlgorithm);
        signature.initSign(key);
        signature.update(challenge);
        byte[] signed = signature.sign();
        signature.initVerify(certificate.getPublicKey());
        signature.update(challenge);
        if (!signature.verify(signed)) {
            throw configuration("client certificate and private key do not match");
        }
    }

    private static List<byte[]> readPem(String value, String label, int maximumBytes,
                                        String requiredType, int maximumBlocks)
            throws ClientException {
        Path path;
        try {
            path = Paths.get(value);
        } catch (RuntimeException error) {
            throw configuration(label + " path must be absolute UTF-8");
        }
        if (!path.isAbsolute() || !validUnicode(value)) {
            throw configuration(label + " path must be absolute UTF-8");
        }
        BasicFileAttributes before = attributes(path, label);
        validateFile(path, before, label, maximumBytes);
        byte[] contents = new byte[(int) before.size()];
        OpenOption[] options = new OpenOption[] {StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS};
        try (FileChannel channel = FileChannel.open(path, options)) {
            BasicFileAttributes opened = attributes(channel, path, label);
            if (!sameIdentity(before, opened)) {
                throw configuration(label + " identity changed during the read");
            }
            ByteBuffer target = ByteBuffer.wrap(contents);
            while (target.hasRemaining()) {
                if (channel.read(target) < 0) {
                    throw configuration(label + " ended before its declared length");
                }
            }
            BasicFileAttributes after = attributes(channel, path, label);
            BasicFileAttributes namedAfter = attributes(path, label);
            if (!sameIdentity(before, after) || !sameIdentity(before, namedAfter)) {
                throw configuration(label + " identity changed during the read");
            }
        } catch (ClientException error) {
            throw error;
        } catch (IOException error) {
            throw configuration(label + " could not be opened or read safely");
        }
        String text;
        try {
            text = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(contents)).toString();
        } catch (CharacterCodingException error) {
            throw configuration(label + " is not valid UTF-8 PEM");
        }
        List<byte[]> blocks = new ArrayList<byte[]>();
        Matcher matcher = PEM.matcher(text);
        int cursor = 0;
        while (matcher.find()) {
            if (!text.substring(cursor, matcher.start()).trim().isEmpty()
                    || !requiredType.equals(matcher.group(1))) {
                throw configuration(label + " is invalid");
            }
            String base64 = matcher.group(2).replaceAll("[\\r\\n\\t ]", "");
            try {
                blocks.add(Base64.getDecoder().decode(base64));
            } catch (IllegalArgumentException error) {
                throw configuration(label + " is invalid");
            }
            if (blocks.size() > maximumBlocks) {
                throw configuration(label + " is invalid");
            }
            cursor = matcher.end();
        }
        if (blocks.isEmpty() || !text.substring(cursor).trim().isEmpty()) {
            throw configuration(label + " is invalid");
        }
        return Collections.unmodifiableList(blocks);
    }

    private static BasicFileAttributes attributes(Path path, String label) throws ClientException {
        try {
            return Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        } catch (IOException error) {
            throw configuration(label + " metadata is unavailable");
        }
    }

    private static BasicFileAttributes attributes(FileChannel channel, Path path, String label)
            throws ClientException {
        try {
            if (channel.size() < 0) { throw new IOException("negative size"); }
            return attributes(path, label);
        } catch (IOException error) {
            throw configuration(label + " metadata is unavailable");
        }
    }

    private static void validateFile(Path path, BasicFileAttributes attributes, String label,
                                     int maximumBytes) throws ClientException {
        if (attributes.isSymbolicLink() || !attributes.isRegularFile()) {
            throw configuration(label + " must be a non-symlink regular file");
        }
        if (attributes.size() <= 0) { throw configuration(label + " is empty"); }
        if (attributes.size() > maximumBytes) {
            throw configuration(label + " exceeds its byte boundary");
        }
        try {
            Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(
                    path, LinkOption.NOFOLLOW_LINKS);
            Set<PosixFilePermission> readOnly = EnumSet.of(PosixFilePermission.OWNER_READ);
            Set<PosixFilePermission> readWrite = EnumSet.of(PosixFilePermission.OWNER_READ,
                    PosixFilePermission.OWNER_WRITE);
            if (!(permissions.equals(readOnly) || permissions.equals(readWrite))) {
                throw configuration(label + " permissions are not private");
            }
        } catch (UnsupportedOperationException ignored) {
            // The platform has no POSIX mode bits; the no-follow identity checks still apply.
        } catch (IOException error) {
            throw configuration(label + " permissions are unavailable");
        }
    }

    private static boolean sameIdentity(BasicFileAttributes left, BasicFileAttributes right) {
        Object leftKey = left.fileKey();
        Object rightKey = right.fileKey();
        return left.size() == right.size() && left.lastModifiedTime().equals(right.lastModifiedTime())
                && (leftKey == null ? rightKey == null : leftKey.equals(rightKey));
    }

    private static boolean validUnicode(String value) {
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (Character.isHighSurrogate(current)) {
                if (++index >= value.length() || !Character.isLowSurrogate(value.charAt(index))) {
                    return false;
                }
            } else if (Character.isLowSurrogate(current) || current == '\0') {
                return false;
            }
        }
        return true;
    }

    private static String canonicalServerName(String value, String urlHost) throws ClientException {
        if (value == null || value.isEmpty() || value.length() > 253 || value.endsWith(".")
                || value.indexOf('*') >= 0 || !ascii(value) || !value.equals(value.toLowerCase(java.util.Locale.ROOT))) {
            throw configuration("server name is not canonical");
        }
        String normalizedHost = stripBrackets(urlHost).toLowerCase(java.util.Locale.ROOT);
        if (!validHost(value) || !value.equals(normalizedHost)) {
            throw configuration("server name must exactly match the canonical base URL host");
        }
        return value;
    }

    private static boolean validHost(String value) {
        if (value.indexOf(':') >= 0) {
            return value.matches("[0-9a-f:]+") && value.indexOf(':') != value.lastIndexOf(':');
        }
        String[] labels = value.split("\\.", -1);
        for (String label : labels) {
            if (label.isEmpty() || label.length() > 63 || label.charAt(0) == '-'
                    || label.charAt(label.length() - 1) == '-') { return false; }
            for (int index = 0; index < label.length(); index++) {
                char current = label.charAt(index);
                if (!((current >= 'a' && current <= 'z') || (current >= '0' && current <= '9')
                        || current == '-')) { return false; }
            }
        }
        return true;
    }

    private static String stripBrackets(String value) {
        return value.startsWith("[") && value.endsWith("]")
                ? value.substring(1, value.length() - 1) : value;
    }

    private static boolean ascii(String value) {
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (current < 0x21 || current > 0x7e) { return false; }
        }
        return true;
    }

    private static ClientException configuration(String message) {
        return new ClientException(ClientException.Kind.CONFIGURATION, message);
    }

    static final class Material {
        private final SSLContext context;
        private final SSLSocketFactory factory;
        private final boolean configured;
        private final boolean serverTrust;
        private final boolean clientIdentity;
        private final String serverName;

        Material(SSLContext context, SSLSocketFactory factory, boolean configured,
                 boolean serverTrust, boolean clientIdentity, String serverName) {
            this.context = context;
            this.factory = factory;
            this.configured = configured;
            this.serverTrust = serverTrust;
            this.clientIdentity = clientIdentity;
            this.serverName = serverName;
        }

        SSLContext context() { return context; }
        SSLSocketFactory factory() { return factory; }
        boolean configured() { return configured; }
        boolean serverTrust() { return serverTrust; }
        boolean clientIdentity() { return clientIdentity; }
        String serverName() { return serverName; }
    }
}
