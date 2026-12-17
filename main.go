package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	pluginName       = "cantus-loadstream"
	maxRPCResponseLineBytes = 16 << 20
	maxRPCRequestLineBytes  = 64 << 20
	defaultMaxBytes         = int64((maxRPCResponseLineBytes - (64 << 10)) / 4)
	maxConfiguredCap        = defaultMaxBytes
)

var pluginVersion = "0.2.0"

type envelope struct {
	ID     json.RawMessage   `json:"id"`
	Method string            `json:"method"`
	Params map[string]any    `json:"params"`
	Result json.RawMessage   `json:"result"`
	Error  json.RawMessage   `json:"error"`
}

type pendingCall struct {
	ch chan envelope
}

type hostCallError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *hostCallError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return "Cantus host call failed: " + e.Code
}

func idKey(value any) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprint(value)
	}
	return string(encoded)
}

func rawIDKey(raw json.RawMessage) string {
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return string(raw)
	}
	return idKey(value)
}

type rpcServer struct {
	in       *bufio.Scanner
	out      *bufio.Writer
	writeMu  sync.Mutex
	pending  sync.Map
	active   sync.Map
	nextID   atomic.Uint64
	maxBytes int64
	timeout  time.Duration
}

func newRPCServer() *rpcServer {
	s := &rpcServer{
		in: bufio.NewScanner(os.Stdin),
		out: bufio.NewWriter(os.Stdout),
		maxBytes: defaultMaxBytes,
		timeout: 30 * time.Second,
	}
	s.in.Buffer(make([]byte, 64*1024), maxRPCRequestLineBytes)
	return s
}

func (s *rpcServer) send(v any) error {
	b, err := json.Marshal(v)
	if err != nil { return err }
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err = s.out.Write(append(b, '\n')); err != nil { return err }
	return s.out.Flush()
}

func (s *rpcServer) reply(id json.RawMessage, result any, rpcErr any) {
	msg := map[string]any{"id": id}
	if rpcErr != nil { msg["error"] = rpcErr } else { msg["result"] = result }
	if err := s.send(msg); err != nil { fmt.Fprintln(os.Stderr, "write RPC response:", err) }
}

func (s *rpcServer) hostCall(ctx context.Context, function string, params any) (json.RawMessage, error) {
	id := fmt.Sprintf("h:%d", s.nextID.Add(1))
	ch := make(chan envelope, 1)
	s.pending.Store(id, pendingCall{ch: ch})
	defer s.pending.Delete(id)

	if err := s.send(map[string]any{
		"id": id, "method": "host_call",
		"params": map[string]any{"function": function, "params": params, "timeoutMs": int(s.timeout.Milliseconds())},
	}); err != nil { return nil, err }

	select {
	case response := <-ch:
		if len(response.Error) > 0 && string(response.Error) != "null" {
			var hostErr hostCallError
			if json.Unmarshal(response.Error, &hostErr) == nil && hostErr.Code != "" {
				return nil, &hostErr
			}
			return nil, fmt.Errorf("Cantus host call failed: %s", response.Error)
		}
		if len(response.Result) == 0 || string(response.Result) == "null" {
			return nil, errors.New("Cantus host returned an empty result")
		}
		return response.Result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *rpcServer) run() error {
	for s.in.Scan() {
		line := bytes.TrimSpace(s.in.Bytes())
		if len(line) == 0 { continue }
		var msg envelope
		if err := json.Unmarshal(line, &msg); err != nil {
			fmt.Fprintln(os.Stderr, "invalid RPC message:", err)
			continue
		}

		if msg.Method == "cancel" {
			if requestID, ok := msg.Params["id"]; ok {
				if value, found := s.active.Load(idKey(requestID)); found {
					value.(context.CancelFunc)()
				}
			}
			continue
		}
		if msg.Method == "" {
			if len(msg.ID) > 0 {
				key := strings.Trim(string(msg.ID), "\"")
				if value, ok := s.pending.Load(key); ok {
					select {
					case value.(pendingCall).ch <- msg:
					default:
					}
				}
			}
			// Ignore unmatched or late host_call responses; they are not requests.
			continue
		}
		if len(msg.ID) == 0 {
			continue
		}

		id := append(json.RawMessage(nil), msg.ID...)
		var requestCtx context.Context
		var requestCancel context.CancelFunc
		requestKey := ""
		if msg.Method == "handle_http" {
			requestCtx, requestCancel = context.WithTimeout(context.Background(), s.timeout)
			requestKey = rawIDKey(id)
			s.active.Store(requestKey, requestCancel)
		}
		go func(req envelope, ctx context.Context, cancel context.CancelFunc, key string) {
			if cancel != nil {
				defer cancel()
				defer s.active.Delete(key)
			}
			switch req.Method {
			case "handshake":
				s.reply(req.ID, map[string]any{
					"name": pluginName, "version": pluginVersion,
					"source_names": []string{}, "protocol": 1, "roles": []string{},
					"capabilities": map[string]any{"routeplanner": false, "http_proxy": false, "mirrors": false},
					"limits": map[string]any{"max_inflight": 8, "max_response_bytes": maxRPCResponseLineBytes},
					"routes": []any{map[string]any{"path": "/v4/loadstream", "methods": []string{"GET", "POST"}}},
				}, nil)
			case "ping":
				s.reply(req.ID, "pong", nil)
			case "handle_http":
				result, err := s.handleHTTP(ctx, req.Params)
				if err != nil {
					s.reply(req.ID, httpResult(502, "upstream_error", err.Error()), nil)
					return
				}
				s.reply(req.ID, result, nil)
			case "load_item", "open_stream", "on_event":
				s.reply(req.ID, nil, nil)
			default:
				s.reply(req.ID, nil, map[string]string{"code": "unknown_method", "message": "unknown method: " + req.Method})
			}
		}(envelope{ID:id, Method:msg.Method, Params:msg.Params}, requestCtx, requestCancel, requestKey)
	}
	if err := s.in.Err(); err != nil { return err }
	return errors.New("Cantus closed plugin stdin")
}

type openStreamResult struct {
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
	HintExt string            `json:"hintExt"`
}

type loadStreamInput struct {
	encodedTrack string
	volume       float64
	position     float64
	filters      map[string]any
	format       string
	itag         float64
}

func (s *rpcServer) handleHTTP(ctx context.Context, params map[string]any) (map[string]any, error) {
	method, _ := params["method"].(string)
	query, _ := params["query"].(string)
	var body []byte
	if method == http.MethodPost {
		var err error
		body, err = rpcBodyBytes(params["body"])
		if err != nil {
			return httpResult(http.StatusBadRequest, "invalid_body", "The POST body must be a JSON object."), nil
		}
	}
	defaultFormat := "raw"
	if strings.EqualFold(strings.TrimSpace(os.Getenv("CANTUS_LOADSTREAM_DEFAULT_FORMAT")), "passthrough") {
		defaultFormat = "passthrough"
	}
	input, err := parseLoadStreamInput(method, query, body, defaultFormat)
	if err != nil {
		return httpResult(http.StatusBadRequest, "invalid_request", err.Error()), nil
	}

	// Cantus exposes source URLs to IPC plugins, not its internal PCM decoder.
	if input.format != "passthrough" {
		return httpResult(http.StatusNotImplemented, "pcm_unavailable",
			"Cantus IPC plugins cannot access the PCM decoder. Use format=passthrough for source audio."), nil
	}
	if input.volume != 100 || input.position != 0 || len(input.filters) != 0 || input.itag != 0 {
		return httpResult(http.StatusNotImplemented, "option_unavailable",
			"Passthrough mode cannot apply volume, seek position, filters, or source itag selection."), nil
	}

	raw, err := s.hostCall(ctx, "sources.open_stream", map[string]any{"track": input.encodedTrack})
	if err != nil {
		return sourceResolutionError(err, ctx.Err()), nil
	}
	var opened openStreamResult
	if err := json.Unmarshal(raw, &opened); err != nil {
		return nil, fmt.Errorf("invalid sources.open_stream response: %w", err)
	}
	rangeHeader := requestHeader(params, "Range")
	if opened.URL == "" {
		return httpResult(http.StatusUnprocessableEntity, "unsupported_stream", "Cantus returned no URL-backed source stream."), nil
	}
	sourceURL, err := url.Parse(opened.URL)
	if err != nil || (sourceURL.Scheme != "http" && sourceURL.Scheme != "https") ||
		sourceURL.Hostname() == "" || sourceURL.User != nil {
		return httpResult(http.StatusBadGateway, "invalid_source_url", "Cantus returned an invalid HTTP(S) source URL."), nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, sourceURL.String(), nil)
	if err != nil {
		return httpResult(http.StatusBadGateway, "invalid_source_url", "Cantus returned an invalid source URL."), nil
	}
	for key, value := range opened.Headers {
		if safeUpstreamHeader(key) && !strings.ContainsAny(value, "\r\n") {
			req.Header.Set(key, value)
		}
	}
	if validRangeHeader(rangeHeader) {
		req.Header.Set("Range", rangeHeader)
	}

	resp, err := safeHTTPClient(s.timeout).Do(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return httpResult(http.StatusGatewayTimeout, "upstream_timeout", "The source request timed out."), nil
		}
		return httpResult(http.StatusBadGateway, "upstream_failed", "The source server could not be reached safely."), nil
	}
	defer resp.Body.Close()
	finalURL := ""
	if resp.Request != nil && resp.Request.URL != nil {
		finalURL = resp.Request.URL.String()
	}
	if isHLSStream(opened.HintExt, finalURL) || isHLSContentType(resp.Header.Get("Content-Type")) {
		return httpResult(http.StatusNotImplemented, "hls_unavailable", "HLS playlist rewriting is not supported by this buffered plugin endpoint."), nil
	}
	if resp.ContentLength > s.maxBytes {
		return httpResult(http.StatusRequestEntityTooLarge, "response_too_large",
			"The source response exceeds the plugin's 4 MiB response-body cap. Request a smaller byte range."), nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, s.maxBytes+1))
	if err != nil {
		return httpResult(http.StatusBadGateway, "upstream_read_failed", "The source response could not be read completely."), nil
	}
	if int64(len(data)) > s.maxBytes {
		return httpResult(http.StatusRequestEntityTooLarge, "response_too_large",
			"The source response exceeds the plugin's 4 MiB response-body cap. Request a smaller byte range."), nil
	}

	headers := map[string]string{"Content-Length": strconv.Itoa(len(data))}
	for _, name := range []string{"Content-Type", "Content-Range", "Accept-Ranges", "ETag", "Last-Modified", "Content-Encoding"} {
		if value := resp.Header.Get(name); value != "" && !strings.ContainsAny(value, "\r\n") {
			headers[name] = value
		}
	}
	if headers["Content-Type"] == "" {
		headers["Content-Type"] = contentTypeFromExtension(opened.HintExt)
	}
	if headers["Accept-Ranges"] == "" {
		headers["Accept-Ranges"] = "none"
	}
	return map[string]any{"status": resp.StatusCode, "headers": headers, "body": byteArray(data)}, nil
}

func parseLoadStreamInput(method, rawQuery string, body []byte, defaultFormat string) (loadStreamInput, error) {
	values := make(map[string]any)
	switch method {
	case http.MethodGet:
		query, err := url.ParseQuery(rawQuery)
		if err != nil {
			return loadStreamInput{}, errors.New("malformed query string")
		}
		for key := range query {
			values[key] = query.Get(key)
		}
	case http.MethodPost:
		if len(body) == 0 || json.Unmarshal(body, &values) != nil {
			return loadStreamInput{}, errors.New("the POST body must be a JSON object")
		}
	default:
		return loadStreamInput{}, errors.New("only GET and POST are supported")
	}

	track, _ := values["encodedTrack"].(string)
	track = strings.TrimSpace(track)
	if track == "" {
		return loadStreamInput{}, errors.New("encodedTrack is required")
	}
	if len(track) > 2*1024*1024 {
		return loadStreamInput{}, errors.New("encodedTrack is too large")
	}

	volume, err := numericValue(values["volume"], 100)
	if err != nil || math.IsNaN(volume) || math.IsInf(volume, 0) || volume < 0 || volume > 1000 {
		return loadStreamInput{}, errors.New("volume must be a number from 0 to 1000")
	}
	positionValue := values["position"]
	if positionValue == nil {
		positionValue = values["t"]
	}
	position, err := numericValue(positionValue, 0)
	if err != nil || math.IsNaN(position) || math.IsInf(position, 0) || position < 0 {
		return loadStreamInput{}, errors.New("position must be a non-negative number")
	}
	itag, err := numericValue(values["itag"], 0)
	if err != nil || math.IsNaN(itag) || math.IsInf(itag, 0) || itag < 0 || math.Trunc(itag) != itag {
		return loadStreamInput{}, errors.New("itag must be a non-negative integer")
	}

	filters, err := parseFilters(values["filters"])
	if err != nil {
		return loadStreamInput{}, err
	}
	format := defaultFormat
	if rawFormat, exists := values["format"]; exists {
		requested, ok := rawFormat.(string)
		if !ok {
			return loadStreamInput{}, errors.New("format must be a string")
		}
		if strings.TrimSpace(requested) != "" {
			format = strings.ToLower(strings.TrimSpace(requested))
		}
	}
	for _, key := range []string{"formats", "listFormats"} {
		switch requested := values[key].(type) {
		case bool:
			if requested {
				format = "formats"
			}
		case string:
			if strings.EqualFold(strings.TrimSpace(requested), "true") {
				format = "formats"
			}
		}
	}
	switch format {
	case "raw", "wav", "formats", "passthrough":
	case "original", "source":
		format = "passthrough"
	default:
		return loadStreamInput{}, errors.New("format must be raw, wav, passthrough, or formats")
	}
	return loadStreamInput{
		encodedTrack: track,
		volume: volume,
		position: position,
		filters: filters,
		format: format,
		itag: itag,
	}, nil
}

func numericValue(value any, fallback float64) (float64, error) {
	if value == nil {
		return fallback, nil
	}
	switch number := value.(type) {
	case float64:
		return number, nil
	case json.Number:
		return number.Float64()
	case string:
		if strings.TrimSpace(number) == "" {
			return fallback, nil
		}
		return strconv.ParseFloat(number, 64)
	default:
		return 0, errors.New("value must be numeric")
	}
}

func parseFilters(value any) (map[string]any, error) {
	if value == nil {
		return map[string]any{}, nil
	}
	switch filters := value.(type) {
	case string:
		var parsed map[string]any
		if err := json.Unmarshal([]byte(filters), &parsed); err != nil || parsed == nil {
			return nil, errors.New("filters must be a JSON object")
		}
		return parsed, nil
	case map[string]any:
		return filters, nil
	default:
		return nil, errors.New("filters must be an object or JSON object string")
	}
}

func rpcBodyBytes(value any) ([]byte, error) {
	if value == nil {
		return nil, nil
	}
	items, ok := value.([]any)
	if !ok || len(items) > 10<<20 {
		return nil, errors.New("invalid or oversized request body")
	}
	out := make([]byte, len(items))
	for index, item := range items {
		number, ok := item.(float64)
		if !ok || number < 0 || number > 255 || math.Trunc(number) != number {
			return nil, errors.New("request body contains an invalid byte")
		}
		out[index] = byte(number)
	}
	return out, nil
}

func requestHeader(params map[string]any, name string) string {
	headers, ok := params["headers"].(map[string]any)
	if !ok {
		return ""
	}
	for key, value := range headers {
		if strings.EqualFold(key, name) {
			if text, ok := value.(string); ok {
				return text
			}
		}
	}
	return ""
}

func validRangeHeader(value string) bool {
	value = strings.TrimSpace(value)
	if len(value) > 256 || !strings.HasPrefix(strings.ToLower(value), "bytes=") || strings.Contains(value, ",") {
		return false
	}
	parts := strings.Split(strings.TrimPrefix(strings.ToLower(value), "bytes="), "-")
	if len(parts) != 2 || (parts[0] == "" && parts[1] == "") {
		return false
	}
	for _, part := range parts {
		if part == "" {
			continue
		}
		if _, err := strconv.ParseUint(part, 10, 63); err != nil {
			return false
		}
	}
	return true
}

func safeUpstreamHeader(name string) bool {
	if !safeHeaderName(name) {
		return false
	}
	switch strings.ToLower(name) {
	case "host", "content-length", "connection", "proxy-connection", "keep-alive",
		"transfer-encoding", "te", "trailer", "upgrade", "range":
		return false
	default:
		return true
	}
}

func isHLSStream(hintExt, sourceURL string) bool {
	extension := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(hintExt)), ".")
	if extension == "m3u" || extension == "m3u8" {
		return true
	}
	parsed, err := url.Parse(sourceURL)
	if err != nil {
		return false
	}
	path := strings.ToLower(parsed.Path)
	return strings.HasSuffix(path, ".m3u") || strings.HasSuffix(path, ".m3u8")
}

func isHLSContentType(contentType string) bool {
	return strings.Contains(strings.ToLower(contentType), "mpegurl")
}

func contentTypeFromExtension(extension string) string {
	switch strings.TrimPrefix(strings.ToLower(strings.TrimSpace(extension)), ".") {
	case "mp3":
		return "audio/mpeg"
	case "m4a", "mp4":
		return "audio/mp4"
	case "webm":
		return "audio/webm"
	case "opus":
		return "audio/ogg; codecs=opus"
	case "ogg", "oga":
		return "audio/ogg"
	case "flac":
		return "audio/flac"
	case "wav":
		return "audio/wav"
	case "aac":
		return "audio/aac"
	case "ts":
		return "video/mp2t"
	default:
		return "application/octet-stream"
	}
}

func safeHTTPClient(timeout time.Duration) *http.Client {
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy: nil,
		DisableCompression: true,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil { return nil, err }
			ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
			if err != nil { return nil, err }
			for _, ip := range ips {
				if !publicIP(ip) { continue }
				return dialer.DialContext(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
			}
			return nil, fmt.Errorf("source host resolves only to non-public addresses")
		},
		TLSHandshakeTimeout: 10 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second,
		DisableKeepAlives: true,
	}
	return &http.Client{
		Transport: transport, Timeout: timeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 { return errors.New("too many redirects") }
			if req.URL.Scheme != "http" && req.URL.Scheme != "https" { return errors.New("unsupported redirect scheme") }
			return nil
		},
	}
}

var blockedIPPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
}

func publicIP(ip netip.Addr) bool {
	if !ip.IsValid() {
		return false
	}
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() ||
		ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() || ip.IsUnspecified() {
		return false
	}
	for _, prefix := range blockedIPPrefixes {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

func safeHeaderName(name string) bool {
	if name == "" { return false }
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", r)) { return false }
	}
	return true
}

func byteArray(data []byte) []int {
	out := make([]int, len(data))
	for i, b := range data { out[i] = int(b) }
	return out
}

func httpResult(status int, code, message string) map[string]any {
	body, _ := json.Marshal(map[string]string{"error": code, "message": message})
	return map[string]any{"status": status, "headers": map[string]string{"Content-Type":"application/json; charset=utf-8"}, "body": byteArray(body)}
}

func sourceResolutionError(err, ctxErr error) map[string]any {
	var hostErr *hostCallError
	if errors.As(err, &hostErr) {
		switch hostErr.Code {
		case "unsupported":
			return httpResult(http.StatusUnprocessableEntity, "unsupported_stream", "This source does not expose a URL-backed stream.")
		case "invalid_request":
			return httpResult(http.StatusBadRequest, "invalid_track", "encodedTrack is invalid.")
		}
	}
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		return httpResult(http.StatusGatewayTimeout, "source_resolution_timeout", "Cantus source resolution timed out.")
	}
	return httpResult(http.StatusBadGateway, "source_resolution_failed", "Cantus could not open this track's source stream.")
}

func main() {
	server := newRPCServer()
	if value, err := strconv.ParseInt(os.Getenv("CANTUS_LOADSTREAM_MAX_BYTES"), 10, 64); err == nil && value > 0 {
		server.maxBytes = value
		if server.maxBytes > maxConfiguredCap { server.maxBytes = maxConfiguredCap }
	}
	if value, err := strconv.Atoi(os.Getenv("CANTUS_LOADSTREAM_TIMEOUT_SECONDS")); err == nil && value >= 1 && value <= 120 {
		server.timeout = time.Duration(value) * time.Second
	}
	if err := server.run(); err != nil && !errors.Is(err, io.EOF) {
		fmt.Fprintln(os.Stderr, "plugin stopped:", err)
		os.Exit(1)
	}
}
