package cogniviumdb

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	grpcDefaultMaximumStreams = 32
	grpcMaximumStreams        = 128
	grpcDefaultCloseTimeout   = 3 * time.Second
	grpcMaximumCloseTimeout   = 30 * time.Second
	grpcMaximumContextBytes   = 256
	grpcProtobufOverhead      = 10
	grpcResponseHeaderBytes   = 32 * 1024
)

type GRPCQueryClientOptions struct {
	MaxConcurrentStreams int
	CloseTimeout         time.Duration
}

type GRPCStreamOptions struct {
	Purpose        string
	Workspace      string
	PageRows       int
	Execution      QueryExecution
	MaxPages       int
	MaxRows        int
	MaxStreamBytes int64
	Timeout        time.Duration
}

type preparedGRPCStream struct {
	url            string
	header         http.Header
	frame          []byte
	timeout        time.Duration
	maxPages       int
	maxRows        int
	maxStreamBytes int64
	maxPageBytes   int64
}

type GRPCQueryClient struct {
	config       validatedConfig
	http         *http.Client
	transport    *http.Transport
	maximum      int
	closeTimeout time.Duration

	mutex         sync.Mutex
	closed        bool
	active        map[*GRPCPageStream]struct{}
	activeChanged chan struct{}
	closeOnce     sync.Once
	closeDone     chan struct{}
	closeError    error
}

type GRPCPageStream struct {
	client   *GRPCQueryClient
	context  context.Context
	cancel   context.CancelFunc
	prepared preparedGRPCStream

	receiveMutex  sync.Mutex
	stateMutex    sync.Mutex
	response      *http.Response
	stopContext   func() bool
	terminalError error
	closed        bool
	finishOnce    sync.Once
	pages         int
	rows          int
	bytes         int64
	complete      bool
}

func NewGRPCQueryClient(config Config, options GRPCQueryClientOptions) (*GRPCQueryClient, error) {
	if config.Transport != nil {
		return nil, errors.New("production gRPC does not accept a custom transport")
	}
	if config.ServerCAFile == "" || config.ClientCertificateFile == "" ||
		config.ClientPrivateKeyFile == "" || config.ServerName == "" {
		return nil, errors.New("production gRPC requires CA and mutual TLS client identity")
	}
	validated, err := config.validate()
	if err != nil {
		return nil, err
	}
	transport, valid := validated.transport.(*http.Transport)
	if !valid {
		return nil, errors.New("production gRPC requires the owned HTTP/2 transport")
	}
	maximum := options.MaxConcurrentStreams
	if maximum == 0 {
		maximum = grpcDefaultMaximumStreams
	}
	if maximum < 1 || maximum > grpcMaximumStreams {
		return nil, invalidRequest("max concurrent gRPC streams must be within 1..=128")
	}
	closeTimeout := options.CloseTimeout
	if closeTimeout == 0 {
		closeTimeout = grpcDefaultCloseTimeout
	}
	if closeTimeout < time.Millisecond || closeTimeout > grpcMaximumCloseTimeout {
		return nil, invalidRequest("gRPC close timeout must be within 1ms..=30s")
	}
	transport.Proxy = nil
	transport.DisableCompression = true
	transport.ForceAttemptHTTP2 = true
	transport.MaxConnsPerHost = 1
	transport.MaxIdleConns = 1
	transport.MaxIdleConnsPerHost = 1
	transport.MaxResponseHeaderBytes = grpcResponseHeaderBytes
	client := &GRPCQueryClient{
		config:        validated,
		transport:     transport,
		maximum:       maximum,
		closeTimeout:  closeTimeout,
		active:        make(map[*GRPCPageStream]struct{}),
		activeChanged: make(chan struct{}, 1),
		closeDone:     make(chan struct{}),
	}
	client.http = &http.Client{
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return client, nil
}

func (client *GRPCQueryClient) StreamPages(ctx context.Context, query map[string]any, options GRPCStreamOptions) (*GRPCPageStream, error) {
	if ctx == nil {
		return nil, invalidRequest("context is required")
	}
	if ctx.Err() != nil {
		return nil, grpcContextError(ctx)
	}
	prepared, err := prepareGRPCStream(client.config, query, options)
	if err != nil {
		return nil, err
	}
	requestContext, cancel := context.WithTimeout(ctx, prepared.timeout)
	stream := &GRPCPageStream{client: client, context: requestContext, cancel: cancel, prepared: prepared}
	client.mutex.Lock()
	if client.closed {
		client.mutex.Unlock()
		cancel()
		return nil, &ClientError{Kind: FailureTransport, Message: "gRPC client is closed"}
	}
	if len(client.active) >= client.maximum {
		client.mutex.Unlock()
		cancel()
		return nil, invalidRequest("gRPC client concurrent stream limit reached")
	}
	client.active[stream] = struct{}{}
	client.mutex.Unlock()
	stream.watchContext()

	request, err := http.NewRequestWithContext(requestContext, http.MethodPost, prepared.url, bytes.NewReader(prepared.frame))
	if err != nil {
		stream.finish()
		return nil, invalidRequest("gRPC request could not be constructed")
	}
	request.GetBody = nil
	request.ContentLength = int64(len(prepared.frame))
	request.Header = prepared.header.Clone()
	response, err := client.http.Do(request)
	if err != nil {
		failure := grpcTransportError(requestContext)
		stream.finish()
		return nil, failure
	}
	if err := validateGRPCResponseHeaders(response); err != nil {
		_ = response.Body.Close()
		stream.finish()
		return nil, err
	}
	if !stream.attach(response) {
		_ = response.Body.Close()
		stream.finish()
		return nil, &ClientError{Kind: FailureCancelled, Message: "gRPC query request was cancelled"}
	}
	return stream, nil
}

func (client *GRPCQueryClient) Close() error {
	client.closeOnce.Do(func() {
		client.mutex.Lock()
		client.closed = true
		streams := make([]*GRPCPageStream, 0, len(client.active))
		for stream := range client.active {
			streams = append(streams, stream)
		}
		client.mutex.Unlock()
		deadline := time.NewTimer(client.closeTimeout)
		defer deadline.Stop()
		for _, stream := range streams {
			stream.cancel()
			go stream.abort()
		}
		client.transport.CloseIdleConnections()
		for {
			client.mutex.Lock()
			remaining := len(client.active)
			client.mutex.Unlock()
			if remaining == 0 {
				break
			}
			select {
			case <-client.activeChanged:
			case <-deadline.C:
				client.closeError = &ClientError{Kind: FailureTimeout, Message: "gRPC client close deadline expired"}
				client.transport.CloseIdleConnections()
				close(client.closeDone)
				return
			}
		}
		close(client.closeDone)
	})
	<-client.closeDone
	return client.closeError
}

func (stream *GRPCPageStream) Recv() (*QueryPage, error) {
	stream.receiveMutex.Lock()
	defer stream.receiveMutex.Unlock()
	stream.stateMutex.Lock()
	if stream.closed {
		failure := stream.terminalError
		stream.stateMutex.Unlock()
		if failure != nil {
			return nil, failure
		}
		return nil, io.EOF
	}
	response := stream.response
	stream.stateMutex.Unlock()
	if response == nil {
		stream.finish()
		return nil, grpcProtocol("gRPC stream has no response body")
	}
	message, err := readGRPCFrame(response.Body, stream.prepared.maxPageBytes+grpcProtobufOverhead)
	if err != nil {
		if err == io.EOF {
			return stream.finishTerminal(response)
		}
		if stream.context.Err() != nil {
			err = grpcContextError(stream.context)
		}
		stream.abortWithError(err)
		return nil, err
	}
	if stream.complete {
		err := grpcProtocol("gRPC query stream returned data after its complete page")
		stream.abortWithError(err)
		return nil, err
	}
	pageJSON, err := decodeGRPCQueryPageMessage(message, stream.prepared.maxPageBytes)
	if err != nil {
		stream.abortWithError(err)
		return nil, err
	}
	projectedBytes := stream.bytes + int64(len(pageJSON))
	if projectedBytes > stream.prepared.maxStreamBytes {
		err := grpcResponseTooLarge(stream.prepared.maxStreamBytes)
		stream.abortWithError(err)
		return nil, err
	}
	if stream.pages+1 > stream.prepared.maxPages {
		err := invalidRequest("gRPC query stream exceeded max pages")
		stream.abortWithError(err)
		return nil, err
	}
	page, err := decodeGRPCQueryPageJSON(pageJSON, stream.prepared.maxPageBytes)
	if err != nil {
		stream.abortWithError(err)
		return nil, err
	}
	projectedRows := stream.rows + len(page.Rows)
	if projectedRows > stream.prepared.maxRows {
		err := invalidRequest("gRPC query stream exceeded max rows")
		stream.abortWithError(err)
		return nil, err
	}
	stream.pages++
	stream.rows = projectedRows
	stream.bytes = projectedBytes
	stream.complete = page.Complete
	return &page, nil
}

func (stream *GRPCPageStream) Close() error {
	stream.abort()
	return nil
}

func (stream *GRPCPageStream) attach(response *http.Response) bool {
	stream.stateMutex.Lock()
	defer stream.stateMutex.Unlock()
	if stream.closed {
		return false
	}
	stream.response = response
	return true
}

func (stream *GRPCPageStream) watchContext() {
	stop := context.AfterFunc(stream.context, func() {
		stream.abortWithError(grpcContextError(stream.context))
	})
	stream.stateMutex.Lock()
	if stream.closed {
		stream.stateMutex.Unlock()
		stop()
		return
	}
	stream.stopContext = stop
	stream.stateMutex.Unlock()
}

func (stream *GRPCPageStream) finishTerminal(response *http.Response) (*QueryPage, error) {
	err := grpcTerminalError(response.Header, response.Trailer)
	if err == nil && (stream.pages == 0 || !stream.complete) {
		err = grpcProtocol("gRPC query stream ended without a complete page")
	}
	stream.finish()
	if err != nil {
		return nil, err
	}
	return nil, io.EOF
}

func (stream *GRPCPageStream) abort() {
	stream.abortWithError(nil)
}

func (stream *GRPCPageStream) abortWithError(failure error) {
	stream.stateMutex.Lock()
	if stream.closed {
		stream.stateMutex.Unlock()
		return
	}
	stream.closed = true
	stream.terminalError = failure
	response := stream.response
	stopContext := stream.stopContext
	stream.stopContext = nil
	stream.stateMutex.Unlock()
	if stopContext != nil {
		stopContext()
	}
	stream.cancel()
	if response != nil {
		_ = response.Body.Close()
	}
	stream.finish()
}

func (stream *GRPCPageStream) finish() {
	stream.finishOnce.Do(func() {
		stream.stateMutex.Lock()
		stream.closed = true
		response := stream.response
		stopContext := stream.stopContext
		stream.stopContext = nil
		stream.stateMutex.Unlock()
		if stopContext != nil {
			stopContext()
		}
		if response != nil {
			_ = response.Body.Close()
		}
		stream.cancel()
		stream.client.release(stream)
	})
}

func (client *GRPCQueryClient) release(stream *GRPCPageStream) {
	client.mutex.Lock()
	delete(client.active, stream)
	client.mutex.Unlock()
	select {
	case client.activeChanged <- struct{}{}:
	default:
	}
}

func prepareGRPCStream(config validatedConfig, query map[string]any, options GRPCStreamOptions) (preparedGRPCStream, error) {
	pageRows := options.PageRows
	if pageRows == 0 {
		pageRows = 1000
	}
	maxPages := options.MaxPages
	if maxPages == 0 {
		maxPages = 100
	}
	maxRows := options.MaxRows
	if maxRows == 0 {
		maxRows = 100_000
	}
	maxStreamBytes := options.MaxStreamBytes
	if maxStreamBytes == 0 {
		maxStreamBytes = config.maxResponseBytes
	}
	timeout := options.Timeout
	if timeout == 0 {
		timeout = config.requestTimeout
	}
	execution := options.Execution
	if execution == "" {
		execution = QueryExecutionMaterialized
	}
	executionValue, err := grpcExecutionValue(execution)
	if err != nil {
		return preparedGRPCStream{}, err
	}
	if pageRows < 1 || pageRows > 4096 || maxPages < 1 || maxPages > 10_000 ||
		maxRows < 1 || maxRows > 10_000_000 || maxStreamBytes < 1 || maxStreamBytes > maxMessageBytes ||
		timeout <= 0 || timeout > config.requestTimeout {
		return preparedGRPCStream{}, invalidRequest("gRPC stream options exceed their page, row, byte or timeout boundary")
	}
	queryJSON, err := encodeGRPCQuery(query)
	if err != nil {
		return preparedGRPCStream{}, err
	}
	if int64(len(queryJSON)) > config.maxRequestBytes {
		return preparedGRPCStream{}, &ClientError{Kind: FailureRequestTooLarge, Message: "gRPC request exceeds its configured byte boundary"}
	}
	message, err := encodeGRPCStreamPagesRequest(queryJSON, pageRows, executionValue)
	if err != nil {
		return preparedGRPCStream{}, err
	}
	frame, err := encodeGRPCFrame(message)
	if err != nil {
		return preparedGRPCStream{}, err
	}
	header := make(http.Header)
	header.Set("Authorization", "Bearer "+config.bearerToken)
	header.Set("Content-Type", "application/grpc+proto")
	header.Set("TE", "trailers")
	header.Set("Grpc-Encoding", "identity")
	header.Set("Grpc-Timeout", grpcTimeoutHeader(timeout))
	header.Set("User-Agent", config.userAgent)
	if options.Purpose != "" {
		value, err := grpcContextValue("purpose", options.Purpose)
		if err != nil {
			return preparedGRPCStream{}, err
		}
		header.Set("X-Cognivium-Purpose", value)
	}
	if options.Workspace != "" {
		value, err := grpcContextValue("workspace", options.Workspace)
		if err != nil {
			return preparedGRPCStream{}, err
		}
		header.Set("X-Cognivium-Workspace", value)
	}
	return preparedGRPCStream{
		url:            strings.TrimSuffix(config.baseURL.String(), "/") + grpcMethodPath,
		header:         header,
		frame:          frame,
		timeout:        timeout,
		maxPages:       maxPages,
		maxRows:        maxRows,
		maxStreamBytes: maxStreamBytes,
		maxPageBytes:   config.maxResponseBytes,
	}, nil
}

func grpcExecutionValue(value QueryExecution) (int, error) {
	switch value {
	case QueryExecutionMaterialized:
		return 1, nil
	case QueryExecutionStreaming:
		return 2, nil
	case QueryExecutionAuto:
		return 3, nil
	default:
		return 0, invalidRequest("execution must be materialized, streaming or auto")
	}
}

func grpcContextValue(name, value string) (string, error) {
	if len(value) < 1 || len(value) > grpcMaximumContextBytes || strings.TrimSpace(value) != value ||
		containsControl(value) || !isASCII(value) {
		return "", invalidRequest(name + " must be bounded canonical ASCII")
	}
	return value, nil
}

func grpcTimeoutHeader(timeout time.Duration) string {
	milliseconds := (timeout + time.Millisecond - 1) / time.Millisecond
	return formatPositiveInt64(int64(milliseconds)) + "m"
}

func formatPositiveInt64(value int64) string {
	if value <= 0 {
		return "1"
	}
	var buffer [20]byte
	index := len(buffer)
	for value > 0 {
		index--
		buffer[index] = byte('0' + value%10)
		value /= 10
	}
	return string(buffer[index:])
}
