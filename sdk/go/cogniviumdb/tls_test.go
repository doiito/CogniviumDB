package cogniviumdb

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func tlsFixture(t *testing.T, name string) (string, string) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		DNSNames:              []string{name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	certificateDER, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	certificate := writeTLSFixture(t, directory, "identity.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificateDER}))
	key := writeTLSFixture(t, directory, "identity.key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	return certificate, key
}

func writeTLSFixture(t *testing.T, directory, name string, contents []byte) string {
	t.Helper()
	path := filepath.Join(directory, name)
	if err := os.WriteFile(path, contents, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestTLS13MaterialIsValidatedAndRedacted(t *testing.T) {
	certificate, key := tlsFixture(t, "localhost")
	config := Config{
		BaseURL:               "https://localhost:8443",
		BearerToken:           "secret-token",
		ServerCAFile:          certificate,
		ClientCertificateFile: certificate,
		ClientPrivateKeyFile:  key,
		ServerName:            "localhost",
	}
	client, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	transport, ok := client.config.transport.(*http.Transport)
	if !ok {
		t.Fatal("default transport is not an HTTP transport")
	}
	if transport.Proxy != nil {
		t.Fatal("default transport must not use environment proxies")
	}
	if transport.TLSClientConfig.MinVersion != tls.VersionTLS13 || transport.TLSClientConfig.MaxVersion != tls.VersionTLS13 {
		t.Fatal("default transport is not TLS 1.3 only")
	}
	if len(transport.TLSClientConfig.Certificates) != 1 || transport.TLSClientConfig.RootCAs == nil {
		t.Fatal("TLS identity or roots were not loaded")
	}
	rendered := fmt.Sprintf("%v %#v", config, config)
	if strings.Contains(rendered, certificate) || strings.Contains(rendered, key) || strings.Contains(rendered, "secret-token") {
		t.Fatal("configuration formatting exposed private material")
	}
}

func TestTLSCombinationsAndIdentityFailBeforeNetwork(t *testing.T) {
	certificate, key := tlsFixture(t, "localhost")
	_, otherKey := tlsFixture(t, "localhost")
	for _, config := range []Config{
		{BaseURL: "https://localhost", BearerToken: "secret-token", ServerCAFile: certificate},
		{BaseURL: "https://localhost", BearerToken: "secret-token", ClientPrivateKeyFile: key, ServerName: "localhost"},
		{BaseURL: "https://localhost", BearerToken: "secret-token", ServerCAFile: certificate, ServerName: "LOCALHOST"},
		{BaseURL: "https://localhost", BearerToken: "secret-token", ClientCertificateFile: certificate, ClientPrivateKeyFile: otherKey, ServerName: "localhost"},
		{BaseURL: "http://localhost", BearerToken: "secret-token", AllowInsecureLoopback: true, ServerCAFile: certificate, ServerName: "localhost"},
	} {
		if _, err := NewClient(config); err == nil {
			t.Fatalf("invalid TLS configuration was accepted: %v", config)
		}
	}
	if _, err := NewClient(Config{
		BaseURL: "https://localhost", BearerToken: "secret-token", ServerCAFile: certificate,
		ServerName: "localhost", Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, nil }),
	}); err == nil {
		t.Fatal("custom transport silently ignored TLS material")
	}
}

func TestTLSFilesRejectLinksAndWidePermissionsWithoutPathEcho(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix permission contract")
	}
	certificate, _ := tlsFixture(t, "localhost")
	link := filepath.Join(t.TempDir(), "identity-link.pem")
	if err := os.Symlink(certificate, link); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{link, certificate} {
		if path == certificate {
			if err := os.Chmod(certificate, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		_, err := NewClient(Config{BaseURL: "https://localhost", BearerToken: "secret-token", ServerCAFile: path, ServerName: "localhost"})
		if err == nil || strings.Contains(err.Error(), path) {
			t.Fatalf("private path contract failed: %v", err)
		}
	}
}
