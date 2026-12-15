package cogniviumdb

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	defaultConnectTimeout   = 5 * time.Second
	defaultRequestTimeout   = 30 * time.Second
	defaultMaxRequestBytes  = 16 * 1024 * 1024
	defaultMaxResponseBytes = 16 * 1024 * 1024
	maxMessageBytes         = 256 * 1024 * 1024
	maxTimeout              = 5 * time.Minute
)

type Config struct {
	BaseURL               string
	BearerToken           string
	ConnectTimeout        time.Duration
	RequestTimeout        time.Duration
	MaxRequestBytes       int64
	MaxResponseBytes      int64
	UserAgent             string
	AllowInsecureLoopback bool
	ServerCAFile          string
	ClientCertificateFile string
	ClientPrivateKeyFile  string
	ServerName            string
	Transport             http.RoundTripper
}

type validatedConfig struct {
	baseURL          *url.URL
	bearerToken      string
	requestTimeout   time.Duration
	maxRequestBytes  int64
	maxResponseBytes int64
	userAgent        string
	transport        http.RoundTripper
}

func (config Config) validate() (validatedConfig, error) {
	connectTimeout := config.ConnectTimeout
	if connectTimeout == 0 {
		connectTimeout = defaultConnectTimeout
	}
	requestTimeout := config.RequestTimeout
	if requestTimeout == 0 {
		requestTimeout = defaultRequestTimeout
	}
	maxRequestBytes := config.MaxRequestBytes
	if maxRequestBytes == 0 {
		maxRequestBytes = defaultMaxRequestBytes
	}
	maxResponseBytes := config.MaxResponseBytes
	if maxResponseBytes == 0 {
		maxResponseBytes = defaultMaxResponseBytes
	}
	userAgent := config.UserAgent
	if userAgent == "" {
		userAgent = "cognivium-go/0.1.0"
	}

	baseURL, err := url.Parse(config.BaseURL)
	if err != nil {
		return validatedConfig{}, fmt.Errorf("invalid base URL: %w", err)
	}
	if !baseURL.IsAbs() || baseURL.Host == "" {
		return validatedConfig{}, errors.New("base URL must be an absolute origin")
	}
	if baseURL.User != nil || baseURL.RawQuery != "" || baseURL.ForceQuery || baseURL.Fragment != "" || (baseURL.Path != "" && baseURL.Path != "/") {
		return validatedConfig{}, errors.New("base URL must be an origin without user-info, path, query or fragment")
	}
	secure := baseURL.Scheme == "https"
	insecureLoopback := baseURL.Scheme == "http" && config.AllowInsecureLoopback && isLoopbackHost(baseURL.Hostname())
	if !secure && !insecureLoopback {
		return validatedConfig{}, errors.New("HTTPS is required unless insecure loopback is explicitly enabled")
	}
	if connectTimeout <= 0 || connectTimeout > maxTimeout || requestTimeout <= 0 || requestTimeout > maxTimeout {
		return validatedConfig{}, errors.New("timeouts must be within 1ns and 5m")
	}
	if maxRequestBytes <= 0 || maxRequestBytes > maxMessageBytes || maxResponseBytes <= 0 || maxResponseBytes > maxMessageBytes {
		return validatedConfig{}, fmt.Errorf("message limits must be within 1..=%d bytes", maxMessageBytes)
	}
	if !validBearerCredential(config.BearerToken) {
		return validatedConfig{}, errors.New("bearer token must be 8..=16384 bytes from the portable credential alphabet")
	}
	if len(userAgent) == 0 || len(userAgent) > 256 || containsControl(userAgent) || !isASCII(userAgent) {
		return validatedConfig{}, errors.New("user agent must be 1..=256 printable ASCII bytes")
	}
	tlsConfig, tlsConfigured, err := clientTLSConfig(baseURL, config)
	if err != nil {
		return validatedConfig{}, err
	}
	if config.Transport != nil && tlsConfigured {
		return validatedConfig{}, errors.New("built-in TLS material cannot be combined with a custom transport")
	}
	transport := config.Transport
	if transport == nil {
		dialer := &net.Dialer{Timeout: connectTimeout, KeepAlive: 30 * time.Second}
		transport = &http.Transport{
			DialContext:           dialer.DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          100,
			MaxIdleConnsPerHost:   16,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   connectTimeout,
			ExpectContinueTimeout: time.Second,
			TLSClientConfig:       tlsConfig,
		}
	}
	baseURL.Path = ""
	return validatedConfig{
		baseURL:          baseURL,
		bearerToken:      config.BearerToken,
		requestTimeout:   requestTimeout,
		maxRequestBytes:  maxRequestBytes,
		maxResponseBytes: maxResponseBytes,
		userAgent:        userAgent,
		transport:        transport,
	}, nil
}

func (config Config) String() string {
	return fmt.Sprintf("Config{BaseURL=%q, BearerToken=[REDACTED], ServerCAFile=%s, ClientCertificateFile=%s, ClientPrivateKeyFile=%s, ServerName=%s}",
		config.BaseURL, configured(config.ServerCAFile), configured(config.ClientCertificateFile),
		configured(config.ClientPrivateKeyFile), configured(config.ServerName))
}

func (config Config) GoString() string { return config.String() }

func configured(value string) string {
	if value == "" {
		return "none"
	}
	return "[CONFIGURED]"
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func containsControl(value string) bool {
	for _, character := range value {
		if character < 0x20 || character == 0x7f {
			return true
		}
	}
	return false
}

func isASCII(value string) bool {
	for _, character := range value {
		if character > 0x7f {
			return false
		}
	}
	return true
}
