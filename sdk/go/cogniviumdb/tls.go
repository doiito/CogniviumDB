package cogniviumdb

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

const (
	maximumCABytes          = 4 * 1024 * 1024
	maximumCertificateBytes = 1024 * 1024
	maximumPrivateKeyBytes  = 64 * 1024
	maximumCACertificates   = 256
	maximumCertificateChain = 16
)

func clientTLSConfig(baseURL *url.URL, config Config) (*tls.Config, bool, error) {
	configured := config.ServerCAFile != "" || config.ClientCertificateFile != "" ||
		config.ClientPrivateKeyFile != "" || config.ServerName != ""
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13}
	if !configured {
		return tlsConfig, false, nil
	}
	if baseURL.Scheme != "https" {
		return nil, false, errors.New("TLS material is only valid for an HTTPS base URL")
	}
	if config.ServerName == "" {
		return nil, false, errors.New("server name is required when TLS material is configured")
	}
	serverName, err := validateServerName(config.ServerName, baseURL.Hostname())
	if err != nil {
		return nil, false, err
	}
	certificatePresent := config.ClientCertificateFile != ""
	keyPresent := config.ClientPrivateKeyFile != ""
	if certificatePresent != keyPresent {
		return nil, false, errors.New("client certificate and private key must be configured together")
	}
	tlsConfig.ServerName = serverName
	if config.ServerCAFile != "" {
		bundle, err := readPrivatePEM(config.ServerCAFile, "server CA bundle", maximumCABytes, "CERTIFICATE", maximumCACertificates)
		if err != nil {
			return nil, false, err
		}
		pool := x509.NewCertPool()
		for _, encoded := range bundle.blocks {
			certificate, parseErr := x509.ParseCertificate(encoded)
			if parseErr != nil {
				return nil, false, errors.New("server CA bundle is invalid")
			}
			pool.AddCert(certificate)
		}
		tlsConfig.RootCAs = pool
	}
	if certificatePresent {
		certificate, err := readPrivatePEM(config.ClientCertificateFile, "client certificate chain", maximumCertificateBytes, "CERTIFICATE", maximumCertificateChain)
		if err != nil {
			return nil, false, err
		}
		key, err := readPrivatePEM(config.ClientPrivateKeyFile, "client private key", maximumPrivateKeyBytes, "PRIVATE KEY", 1)
		if err != nil {
			return nil, false, err
		}
		defer key.clear()
		identity, pairErr := tls.X509KeyPair(certificate.bytes, key.bytes)
		if pairErr != nil {
			return nil, false, errors.New("client certificate and private key are invalid")
		}
		tlsConfig.Certificates = []tls.Certificate{identity}
	}
	return tlsConfig, true, nil
}

type pemSnapshot struct {
	bytes  []byte
	blocks [][]byte
}

func (snapshot *pemSnapshot) clear() {
	clear(snapshot.bytes)
	for _, block := range snapshot.blocks {
		clear(block)
	}
}

func readPrivatePEM(path, label string, maximum int64, requiredType string, maximumBlocks int) (pemSnapshot, error) {
	if !filepath.IsAbs(path) || !utf8.ValidString(path) || strings.IndexByte(path, 0) >= 0 {
		return pemSnapshot{}, fmt.Errorf("%s path must be absolute UTF-8", label)
	}
	before, err := os.Lstat(path)
	if err != nil {
		return pemSnapshot{}, fmt.Errorf("%s metadata is unavailable", label)
	}
	if err := validatePrivateInfo(before, label, maximum); err != nil {
		return pemSnapshot{}, err
	}
	file, err := openPrivate(path)
	if err != nil {
		return pemSnapshot{}, fmt.Errorf("%s could not be opened safely", label)
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !sameFileIdentity(before, opened) {
		return pemSnapshot{}, fmt.Errorf("%s identity changed during the read", label)
	}
	contents, err := io.ReadAll(io.LimitReader(file, maximum+1))
	if err != nil {
		return pemSnapshot{}, fmt.Errorf("%s could not be read", label)
	}
	if len(contents) == 0 {
		return pemSnapshot{}, fmt.Errorf("%s is empty", label)
	}
	if int64(len(contents)) > maximum {
		return pemSnapshot{}, fmt.Errorf("%s exceeds its byte boundary", label)
	}
	after, descriptorErr := file.Stat()
	namedAfter, namedErr := os.Lstat(path)
	if descriptorErr != nil || namedErr != nil || !sameFileIdentity(before, after) || !sameFileIdentity(before, namedAfter) {
		clear(contents)
		return pemSnapshot{}, fmt.Errorf("%s identity changed during the read", label)
	}
	remaining := contents
	blocks := make([][]byte, 0, maximumBlocks)
	for len(bytes.TrimSpace(remaining)) != 0 {
		block, rest := pem.Decode(remaining)
		if block == nil || block.Type != requiredType || len(block.Headers) != 0 {
			clear(contents)
			return pemSnapshot{}, fmt.Errorf("%s is invalid", label)
		}
		blocks = append(blocks, block.Bytes)
		if len(blocks) > maximumBlocks {
			clear(contents)
			return pemSnapshot{}, fmt.Errorf("%s is invalid", label)
		}
		remaining = rest
	}
	if len(blocks) == 0 {
		clear(contents)
		return pemSnapshot{}, fmt.Errorf("%s is invalid", label)
	}
	return pemSnapshot{bytes: contents, blocks: blocks}, nil
}

func validatePrivateInfo(info os.FileInfo, label string, maximum int64) error {
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("%s must be a non-symlink regular file", label)
	}
	if info.Size() <= 0 {
		return fmt.Errorf("%s is empty", label)
	}
	if info.Size() > maximum {
		return fmt.Errorf("%s exceeds its byte boundary", label)
	}
	if permissions := info.Mode().Perm(); permissions != 0o400 && permissions != 0o600 {
		return fmt.Errorf("%s permissions are not private", label)
	}
	return nil
}

func sameFileIdentity(left, right os.FileInfo) bool {
	return left != nil && right != nil && os.SameFile(left, right) && left.Size() == right.Size() && left.ModTime() == right.ModTime()
}

func validateServerName(serverName, urlHost string) (string, error) {
	if serverName == "" || len(serverName) > 253 || !isASCII(serverName) || strings.HasSuffix(serverName, ".") ||
		strings.Contains(serverName, "*") || containsControl(serverName) || strings.ContainsAny(serverName, " \t\r\n") {
		return "", errors.New("server name is not canonical")
	}
	canonical, err := canonicalHost(serverName)
	if err != nil || serverName != canonical {
		return "", errors.New("server name is not canonical")
	}
	expected, err := canonicalHost(urlHost)
	if err != nil || canonical != expected {
		return "", errors.New("server name must exactly match the canonical base URL host")
	}
	return canonical, nil
}

func canonicalHost(value string) (string, error) {
	if address := net.ParseIP(value); address != nil {
		return address.String(), nil
	}
	for _, label := range strings.Split(value, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", errors.New("invalid DNS name")
		}
		for _, character := range label {
			if !((character >= 'a' && character <= 'z') || (character >= '0' && character <= '9') || character == '-') {
				return "", errors.New("invalid DNS name")
			}
		}
	}
	return value, nil
}

func clear(value []byte) {
	for index := range value {
		value[index] = 0
	}
}
