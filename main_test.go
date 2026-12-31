package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPublicIP(t *testing.T) {
	tests := []struct {
		ip   string
		want bool
	}{
		{"8.8.8.8", true},
		{"1.1.1.1", true},
		{"127.0.0.1", false},
		{"10.0.0.1", false},
		{"192.168.1.1", false},
		{"169.254.169.254", false},
		{"::1", false},
		{"fc00::1", false},
		{"2606:4700:4700::1111", true},
		{"100.64.0.1", false},
		{"192.0.2.1", false},
		{"198.18.0.1", false},
		{"2001:db8::1", false},
		{"2001:1::1", false},
		{"2002:0808:0808::1", false},
		{"64:ff9b::0808:0808", false},
	}
	for _, tt := range tests {
		t.Run(tt.ip, func(t *testing.T) {
			if got := publicIP(netip.MustParseAddr(tt.ip)); got != tt.want {
				t.Fatalf("publicIP(%s) = %v, want %v", tt.ip, got, tt.want)
			}
		})
	}
}

func TestSafeHeaderName(t *testing.T) {
	for _, name := range []string{"Range", "If-Range", "User-Agent", "X-Test_1"} {
		if !safeHeaderName(name) {
			t.Errorf("safeHeaderName(%q) = false", name)
		}
	}
	for _, name := range []string{"", "Bad Header", "X-Test\r\nInjected: yes", "X:Bad"} {
		if safeHeaderName(name) {
			t.Errorf("safeHeaderName(%q) = true", name)
		}
	}
}

func TestSafeUpstreamHeader(t *testing.T) {
	for _, name := range []string{"User-Agent", "Referer", "Cookie"} {
		if !safeUpstreamHeader(name) {
			t.Errorf("safeUpstreamHeader(%q) = false", name)
		}
	}
	for _, name := range []string{"Host", "Content-Length", "Connection", "Transfer-Encoding", "Range"} {
		if safeUpstreamHeader(name) {
			t.Errorf("safeUpstreamHeader(%q) = true", name)
		}
	}
}

func TestByteArray(t *testing.T) {
	got := byteArray([]byte{0, 1, 127, 255})
	want := []int{0, 1, 127, 255}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

func TestCantusResponseLimit(t *testing.T) {
	if maxRPCResponseLineBytes != 16<<20 {
		t.Fatalf("maxRPCResponseLineBytes = %d, want 16 MiB", maxRPCResponseLineBytes)
	}
	if defaultMaxBytes != (maxRPCResponseLineBytes-(64<<10))/4 {
		t.Fatalf("defaultMaxBytes = %d, want 4-byte JSON-array worst-case cap", defaultMaxBytes)
	}
	if maxConfiguredCap != defaultMaxBytes {
		t.Fatalf("maxConfiguredCap = %d, want %d", maxConfiguredCap, defaultMaxBytes)
	}
}

func TestMaximumBodyFitsCantusRPCResponseLine(t *testing.T) {
	body := byteArray(bytes.Repeat([]byte{255}, int(defaultMaxBytes)))
	response := map[string]any{
		"id": "7",
		"result": map[string]any{
			"status":  200,
			"headers": map[string]string{"Content-Type": "audio/mpeg"},
			"body":    body,
		},
	}
	line, err := json.Marshal(response)
	if err != nil {
		t.Fatal(err)
	}
	if len(line) >= maxRPCResponseLineBytes {
		t.Fatalf("RPC response line is %d bytes; must be below %d", len(line), maxRPCResponseLineBytes)
	}
}

func TestOpenStreamResultMatchesCantusHostBridge(t *testing.T) {
	var opened openStreamResult
	if err := json.Unmarshal([]byte(`{"url":"https://example.com/a","headers":{"User-Agent":"cantus"},"hintExt":"mp3"}`), &opened); err != nil {
		t.Fatal(err)
	}
	if opened.URL != "https://example.com/a" || opened.HintExt != "mp3" || opened.Headers["User-Agent"] != "cantus" {
		t.Fatalf("unexpected Cantus open_stream result: %#v", opened)
	}
}

func TestHLSDetection(t *testing.T) {
	cases := []struct {
		hintExt string
		url     string
		content string
		want    bool
	}{
		{hintExt: "m3u8", want: true},
		{url: "https://example.com/live/index.m3u8?token=x", want: true},
		{content: "application/vnd.apple.mpegurl", want: true},
		{hintExt: "mp3", url: "https://example.com/audio.mp3", content: "audio/mpeg", want: false},
	}
	for _, test := range cases {
		got := isHLSStream(test.hintExt, test.url) || isHLSContentType(test.content)
		if got != test.want {
			t.Errorf("HLS detection for %#v = %v, want %v", test, got, test.want)
		}
	}
}

func TestParseLoadStreamGET(t *testing.T) {
	got, err := parseLoadStreamInput(
		"GET",
		"encodedTrack=abc123&volume=100&position=0&filters=%7B%7D&format=passthrough",
		nil,
		"raw",
	)
	if err != nil {
		t.Fatal(err)
	}
	if got.encodedTrack != "abc123" || got.format != "passthrough" || got.volume != 100 || got.position != 0 {
		t.Fatalf("unexpected parsed request: %#v", got)
	}
}

func TestParseLoadStreamPOST(t *testing.T) {
	body := []byte(`{"encodedTrack":"abc123","volume":100,"position":0,"filters":{},"format":"passthrough"}`)
	got, err := parseLoadStreamInput("POST", "", body, "raw")
	if err != nil {
		t.Fatal(err)
	}
	if got.encodedTrack != "abc123" || got.format != "passthrough" {
		t.Fatalf("unexpected parsed request: %#v", got)
	}
}

func TestParseLoadStreamDefaultsToRaw(t *testing.T) {
	got, err := parseLoadStreamInput("GET", "encodedTrack=abc123", nil, "raw")
	if err != nil {
		t.Fatal(err)
	}
	if got.format != "raw" || got.volume != 100 || got.position != 0 {
		t.Fatalf("unexpected defaults: %#v", got)
	}
}

func TestParseLoadStreamRejectsInvalidRequests(t *testing.T) {
	tests := []struct {
		name  string
		query string
	}{
		{"missing encodedTrack", "volume=100"},
		{"invalid volume", "encodedTrack=abc&volume=1001"},
		{"negative position", "encodedTrack=abc&position=-1"},
		{"unknown format", "encodedTrack=abc&format=unknown"},
		{"zero itag", "encodedTrack=abc&itag=0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseLoadStreamInput("GET", tt.query, nil, "raw"); err == nil {
				t.Fatal("expected request validation error")
			}
		})
	}
}

func TestParseLoadStreamMatchesNodeLinkQueryQuirks(t *testing.T) {
	// Go's query parser turns '+' into spaces; NodeLink restores base64 '+'.
	got, err := parseLoadStreamInput("GET", "encodedTrack=abc+def&filters=not-json", nil, "raw")
	if err != nil {
		t.Fatal(err)
	}
	if got.encodedTrack != "abc+def" {
		t.Fatalf("encodedTrack = %q, want abc+def", got.encodedTrack)
	}
	if len(got.filters) != 0 {
		t.Fatalf("invalid GET filters should be ignored, got %#v", got.filters)
	}
	got, err = parseLoadStreamInput("GET", "encodedTrack=abc&filters=null", nil, "raw")
	if err != nil || len(got.filters) != 0 {
		t.Fatalf("null GET filters should be ignored, got %#v err=%v", got.filters, err)
	}
	if _, err := parseLoadStreamInput("POST", "", []byte(`{"encodedTrack":"abc","filters":"not-json"}`), "raw"); err == nil {
		t.Fatal("invalid POST filters must be rejected")
	}
}

func TestParseLoadStreamSupportsNodeLinkAliases(t *testing.T) {
	got, err := parseLoadStreamInput("GET", "encodedTrack=abc&t=1200&format=source", nil, "raw")
	if err != nil {
		t.Fatal(err)
	}
	if got.position != 1200 || got.format != "passthrough" {
		t.Fatalf("unexpected normalized request: %#v", got)
	}
}

func TestParseLoadStreamFormatFlags(t *testing.T) {
	cases := []struct {
		name   string
		method string
		query  string
		body   []byte
	}{
		{name: "GET formats", method: "GET", query: "encodedTrack=abc&formats=true"},
		{name: "GET listFormats", method: "GET", query: "encodedTrack=abc&listFormats=true"},
		{name: "POST formats boolean", method: "POST", body: []byte(`{"encodedTrack":"abc","formats":true}`)},
		{name: "POST listFormats boolean", method: "POST", body: []byte(`{"encodedTrack":"abc","listFormats":true}`)},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			got, err := parseLoadStreamInput(test.method, test.query, test.body, "raw")
			if err != nil {
				t.Fatal(err)
			}
			if got.format != "formats" {
				t.Fatalf("format = %q, want formats", got.format)
			}
		})
	}
	if _, err := parseLoadStreamInput("POST", "", []byte(`{"encodedTrack":"abc","format":true}`), "raw"); err == nil {
		t.Fatal("expected non-string format to be rejected")
	}
}

func TestRequestIDKey(t *testing.T) {
	raw := json.RawMessage("7")
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if rawIDKey(raw) != idKey(decoded) {
		t.Fatalf("raw ID key %q does not match cancel ID key %q", rawIDKey(raw), idKey(decoded))
	}
	if rawIDKey(json.RawMessage(`"7"`)) == idKey(decoded) {
		t.Fatal("string and numeric request IDs must remain distinct")
	}
}

func TestHostCallError(t *testing.T) {
	var got hostCallError
	if err := json.Unmarshal([]byte(`{"code":"unsupported","message":"not URL-backed"}`), &got); err != nil {
		t.Fatal(err)
	}
	if got.Code != "unsupported" || got.Error() != "not URL-backed" {
		t.Fatalf("unexpected host call error: %#v", got)
	}
}

func TestSourceResolutionErrorClassification(t *testing.T) {
	tests := []struct {
		name    string
		err     error
		ctxErr  error
		status  int
		wantErr string
	}{
		{
			name:    "invalid track is a client error",
			err:     &hostCallError{Code: "invalid_request", Message: "decode error"},
			status:  400,
			wantErr: "invalid_track",
		},
		{
			name:    "unsupported stream stays explicit",
			err:     &hostCallError{Code: "unsupported", Message: "not URL-backed"},
			status:  422,
			wantErr: "unsupported_stream",
		},
		{
			name:    "resolution timeout",
			err:     errors.New("host call timed out"),
			ctxErr:  context.DeadlineExceeded,
			status:  504,
			wantErr: "source_resolution_timeout",
		},
		{
			name:    "other host errors are upstream failures",
			err:     errors.New("source error"),
			status:  502,
			wantErr: "source_resolution_failed",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response := sourceResolutionError(tt.err, tt.ctxErr)
			encodedBody, ok := response["body"].([]int)
			if !ok {
				t.Fatalf("unexpected response body type %T", response["body"])
			}
			bodyValues := make([]any, len(encodedBody))
			for i, value := range encodedBody {
				bodyValues[i] = float64(value)
			}
			body, err := rpcBodyBytes(bodyValues)
			if err != nil {
				t.Fatal(err)
			}
			var payload map[string]string
			if err := json.Unmarshal(body, &payload); err != nil {
				t.Fatal(err)
			}
			if response["status"] != tt.status || payload["error"] != tt.wantErr {
				t.Fatalf("got status/error %v/%q, want %d/%q", response["status"], payload["error"], tt.status, tt.wantErr)
			}
		})
	}
}

func TestRPCBodyBytes(t *testing.T) {
	got, err := rpcBodyBytes([]any{float64(123), float64(125)})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "{}" {
		t.Fatalf("got %q, want %q", got, "{}")
	}
	if _, err := rpcBodyBytes([]any{float64(256)}); err == nil {
		t.Fatal("expected invalid byte error")
	}
}

func TestValidRangeHeader(t *testing.T) {
	for _, header := range []string{"bytes=0-1023", "bytes=100-", "bytes=-512"} {
		if !validRangeHeader(header) {
			t.Errorf("validRangeHeader(%q) = false", header)
		}
	}
	for _, header := range []string{"items=0-10", "bytes=0-1,4-5", "bytes=abc-def"} {
		if validRangeHeader(header) {
			t.Errorf("validRangeHeader(%q) = true", header)
		}
	}
}

func TestResolvePassthroughContentType(t *testing.T) {
	cases := []struct {
		upstream string
		hint     string
		want     string
	}{
		{"audio/mpeg", "webm", "audio/mpeg"},
		{"application/octet-stream", "mp3", "audio/mpeg"},
		{"", "flac", "audio/flac"},
		{"application/octet-stream", "", "application/octet-stream"},
	}
	for _, test := range cases {
		if got := resolvePassthroughContentType(test.upstream, test.hint); got != test.want {
			t.Errorf("resolvePassthroughContentType(%q, %q) = %q, want %q", test.upstream, test.hint, got, test.want)
		}
	}
}

type testHostResponder func(function string, params map[string]any) (any, *hostCallError)

type testHost struct {
	t             *testing.T
	server        *rpcServer
	input         *io.PipeWriter
	output        *io.PipeWriter
	outReader     *io.PipeReader
	sourceURL     string
	writeMu       sync.Mutex
	hostMu        sync.Mutex
	hostResponder testHostResponder
	messages      chan map[string]any
	closedOnce    sync.Once
}

func startTestHost(t *testing.T, sourceURL string, client *http.Client) *testHost {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	server := newRPCServerIO(inR, outW)
	server.timeout = 2 * time.Second
	server.testHTTPClient = client
	host := &testHost{
		t:         t,
		server:    server,
		input:     inW,
		output:    outW,
		outReader: outR,
		sourceURL: sourceURL,
		messages:  make(chan map[string]any, 4096),
	}
	go func() { _ = server.run() }()
	go func() {
		scanner := bufio.NewScanner(outR)
		scanner.Buffer(make([]byte, 64*1024), 32<<20)
		for scanner.Scan() {
			var msg map[string]any
			if json.Unmarshal(scanner.Bytes(), &msg) != nil {
				continue
			}
			if method, _ := msg["method"].(string); method == "host_call" {
				callParams, _ := msg["params"].(map[string]any)
				function, _ := callParams["function"].(string)
				params, _ := callParams["params"].(map[string]any)
				host.hostMu.Lock()
				responder := host.hostResponder
				host.hostMu.Unlock()
				if responder != nil {
					result, callErr := responder(function, params)
					if callErr != nil {
						host.write(map[string]any{"id": msg["id"], "error": callErr})
					} else {
						host.write(map[string]any{"id": msg["id"], "result": result})
					}
					continue
				}
				if strings.HasPrefix(function, "audio.") {
					host.write(map[string]any{
						"id": msg["id"],
						"error": map[string]any{
							"code":    "unknown_method",
							"message": "unknown host function `" + function + "`",
						},
					})
					continue
				}
				host.write(map[string]any{
					"id": msg["id"],
					"result": map[string]any{
						"url":     host.sourceURL,
						"headers": map[string]any{},
						"hintExt": "mp3",
					},
				})
				continue
			}
			host.messages <- msg
		}
	}()
	t.Cleanup(host.close)
	return host
}

func (h *testHost) setHostResponder(responder testHostResponder) {
	h.hostMu.Lock()
	defer h.hostMu.Unlock()
	h.hostResponder = responder
}

func (h *testHost) write(value any) {
	h.writeMu.Lock()
	defer h.writeMu.Unlock()
	line, _ := json.Marshal(value)
	_, _ = h.input.Write(append(line, '\n'))
}

func (h *testHost) send(value any) {
	h.write(value)
}

func (h *testHost) close() {
	h.closedOnce.Do(func() {
		_ = h.input.Close()
		_ = h.output.Close()
		_ = h.outReader.Close()
	})
}

func (h *testHost) nextMessage(label string) map[string]any {
	h.t.Helper()
	select {
	case msg := <-h.messages:
		return msg
	case <-time.After(3 * time.Second):
		h.t.Fatalf("timed out waiting for %s", label)
		return nil
	}
}

func (h *testHost) waitFor(label string, predicate func(map[string]any) bool) map[string]any {
	h.t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case msg := <-h.messages:
			if predicate(msg) {
				return msg
			}
		case <-deadline:
			h.t.Fatalf("timed out waiting for %s", label)
			return nil
		}
	}
}

func idIs(value any, want float64) bool {
	number, ok := value.(float64)
	return ok && number == want
}

func chunkBytes(t *testing.T, data any) []byte {
	t.Helper()
	items, ok := data.([]any)
	if !ok {
		t.Fatalf("stream chunk data is %T, want []any", data)
	}
	out := make([]byte, len(items))
	for index, item := range items {
		number, ok := item.(float64)
		if !ok || number < 0 || number > 255 {
			t.Fatalf("invalid chunk byte %v", item)
		}
		out[index] = byte(number)
	}
	return out
}

func readStreamBody(t *testing.T, host *testHost, streamID string) (status float64, headers map[string]any, body []byte) {
	t.Helper()
	reply := host.waitFor("stream head reply", func(msg map[string]any) bool {
		_, hasID := msg["id"]
		return hasID
	})
	head, ok := reply["result"].(map[string]any)
	if !ok {
		t.Fatalf("stream head reply missing result: %#v", reply)
	}
	status, _ = head["status"].(float64)
	headers, _ = head["headers"].(map[string]any)
	for {
		msg := host.waitFor("stream chunk or end", func(msg map[string]any) bool {
			method, _ := msg["method"].(string)
			if method != "http_stream_chunk" && method != "http_stream_end" && method != "http_stream_error" {
				return false
			}
			params, _ := msg["params"].(map[string]any)
			return params["stream_id"] == streamID
		})
		method, _ := msg["method"].(string)
		params, _ := msg["params"].(map[string]any)
		switch method {
		case "http_stream_error":
			t.Fatalf("stream error: %v", params["message"])
		case "http_stream_end":
			return status, headers, body
		case "http_stream_chunk":
			body = append(body, chunkBytes(t, params["data"])...)
		}
	}
}

func TestStreamingHandshakeAndFullPassthrough(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789abcdef"), 1024)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "bytes=4-11" {
			t.Errorf("Range header = %q, want bytes=4-11", r.Header.Get("Range"))
		}
		w.Header().Set("Content-Type", "audio/mpeg")
		w.Header().Set("Content-Length", "16384")
		w.Header().Set("Accept-Ranges", "bytes")
		_, _ = w.Write(payload)
	}))
	defer upstream.Close()

	host := startTestHost(t, upstream.URL+"/song.mp3", upstream.Client())
	host.server.maxBytes = 1024
	host.server.streamChunkBytes = 1024

	host.send(map[string]any{
		"id":     1,
		"method": "handshake",
		"params": map[string]any{"protocol": 1, "config": map[string]any{}},
	})
	handshake := host.waitFor("handshake reply", func(msg map[string]any) bool { return idIs(msg["id"], 1) })
	result, _ := handshake["result"].(map[string]any)
	routes, _ := result["routes"].([]any)
	if len(routes) != 1 {
		t.Fatalf("routes = %#v, want one route", routes)
	}
	route, _ := routes[0].(map[string]any)
	if route["path"] != "/v4/loadstream" || route["streaming"] != true {
		t.Fatalf("route = %#v, want streaming /v4/loadstream", route)
	}
	methods, _ := route["methods"].([]any)
	if len(methods) != 4 || methods[0] != "GET" || methods[1] != "HEAD" || methods[2] != "POST" || methods[3] != "OPTIONS" {
		t.Fatalf("route methods = %#v, want GET, HEAD, POST, OPTIONS", route["methods"])
	}

	host.send(map[string]any{
		"id":     2,
		"method": "handle_http_stream",
		"params": map[string]any{
			"method":    "GET",
			"path":      "/v4/loadstream",
			"query":     "encodedTrack=abc&format=passthrough",
			"headers":   map[string]any{"Range": "bytes=4-11"},
			"body":      []any{},
			"params":    map[string]any{},
			"stream_id": "stream-1",
		},
	})
	status, headers, body := readStreamBody(t, host, "stream-1")
	if status != http.StatusOK {
		t.Fatalf("status = %v, want 200", status)
	}
	if headers["Content-Type"] != "audio/mpeg" || headers["Content-Length"] != "16384" {
		t.Fatalf("headers = %#v", headers)
	}
	if headers["Access-Control-Allow-Origin"] != "*" || headers["Access-Control-Expose-Headers"] == "" {
		t.Fatalf("missing CORS headers = %#v", headers)
	}
	if headers["X-NodeLink-Passthrough"] != "true" || headers["X-NodeLink-Format"] != "mp3" {
		t.Fatalf("missing NodeLink metadata headers = %#v", headers)
	}
	if !bytes.Equal(body, payload) {
		t.Fatalf("streamed %d bytes, want %d", len(body), len(payload))
	}
}

func TestOptionsPreflightAndCORSHeaders(t *testing.T) {
	host := startTestHost(t, "https://example.com/never.mp3", nil)
	for method, id := range map[string]int{"handle_http": 20, "handle_http_stream": 21} {
		params := map[string]any{
			"method":  "OPTIONS",
			"path":    "/v4/loadstream",
			"query":   "",
			"headers": map[string]any{},
			"body":    []any{},
			"params":  map[string]any{},
		}
		if method == "handle_http_stream" {
			params["stream_id"] = "stream-options"
		}
		host.send(map[string]any{"id": id, "method": method, "params": params})
		if method == "handle_http" {
			reply := host.waitFor("options reply", func(msg map[string]any) bool { return idIs(msg["id"], float64(id)) })
			result, _ := reply["result"].(map[string]any)
			if result["status"] != float64(http.StatusNoContent) {
				t.Fatalf("OPTIONS status = %#v", result)
			}
			headers, _ := result["headers"].(map[string]any)
			if headers["Access-Control-Allow-Origin"] != "*" || !strings.Contains(headers["Access-Control-Allow-Methods"].(string), "OPTIONS") {
				t.Fatalf("OPTIONS headers = %#v", headers)
			}
			continue
		}
		status, headers, body := readStreamBody(t, host, "stream-options")
		if status != http.StatusNoContent || len(body) != 0 {
			t.Fatalf("stream OPTIONS status=%v body=%q", status, body)
		}
		if headers["Access-Control-Allow-Origin"] != "*" || headers["Access-Control-Expose-Headers"] == "" {
			t.Fatalf("stream OPTIONS headers = %#v", headers)
		}
	}
}

func TestHandleHTTPStreamStreamsValidationErrors(t *testing.T) {
	host := startTestHost(t, "https://example.com/never.mp3", nil)
	host.send(map[string]any{
		"id":     7,
		"method": "handle_http_stream",
		"params": map[string]any{
			"method":    "GET",
			"path":      "/v4/loadstream",
			"query":     "",
			"headers":   map[string]any{},
			"body":      []any{},
			"params":    map[string]any{},
			"stream_id": "stream-error",
		},
	})
	status, headers, body := readStreamBody(t, host, "stream-error")
	if status != http.StatusBadRequest {
		t.Fatalf("status = %v, want 400", status)
	}
	if headers["Content-Type"] != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %v", headers["Content-Type"])
	}
	var payload map[string]string
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("error body is not JSON: %v (%q)", err, body)
	}
	if payload["error"] != "invalid_request" {
		t.Fatalf("error = %q, want invalid_request", payload["error"])
	}
}

func TestHTTPCancelStopsStreamingUpstream(t *testing.T) {
	canceled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(canceled)
	}))
	defer upstream.Close()

	host := startTestHost(t, upstream.URL+"/live.mp3", upstream.Client())
	host.send(map[string]any{
		"id":     9,
		"method": "handle_http_stream",
		"params": map[string]any{
			"method":    "GET",
			"path":      "/v4/loadstream",
			"query":     "encodedTrack=abc&format=passthrough",
			"headers":   map[string]any{},
			"body":      []any{},
			"params":    map[string]any{},
			"stream_id": "stream-cancel",
		},
	})
	reply := host.waitFor("stream head", func(msg map[string]any) bool { return idIs(msg["id"], 9) })
	if result, _ := reply["result"].(map[string]any); result["status"] != float64(http.StatusOK) {
		t.Fatalf("unexpected head: %#v", reply)
	}
	host.send(map[string]any{"method": "http_cancel", "params": map[string]any{"stream_id": "stream-cancel"}})
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream request was not cancelled after http_cancel")
	}
}

func byteValues(data []byte) []any {
	out := make([]any, len(data))
	for index, value := range data {
		out[index] = float64(value)
	}
	return out
}

func TestHandleHTTPStreamPOSTAndUpstreamError(t *testing.T) {
	seenMethod := make(chan string, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenMethod <- r.Method
		http.Error(w, "upstream unavailable", http.StatusServiceUnavailable)
	}))
	defer upstream.Close()

	host := startTestHost(t, upstream.URL+"/song.mp3", upstream.Client())
	body, _ := json.Marshal(map[string]any{"encodedTrack": "abc", "format": "passthrough"})
	host.send(map[string]any{
		"id":     11,
		"method": "handle_http_stream",
		"params": map[string]any{
			"method":    "POST",
			"path":      "/v4/loadstream",
			"query":     "",
			"headers":   map[string]any{},
			"body":      byteValues(body),
			"params":    map[string]any{},
			"stream_id": "stream-post",
		},
	})
	status, headers, payload := readStreamBody(t, host, "stream-post")
	if status != http.StatusBadGateway {
		t.Fatalf("status = %v, want 502", status)
	}
	if headers["Content-Type"] != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %v", headers["Content-Type"])
	}
	var errorBody map[string]string
	if err := json.Unmarshal(payload, &errorBody); err != nil {
		t.Fatalf("error body is not JSON: %v (%q)", err, payload)
	}
	if errorBody["error"] != "upstream_failed" {
		t.Fatalf("error = %q, want upstream_failed", errorBody["error"])
	}
	if method := <-seenMethod; method != http.MethodGet {
		t.Fatalf("upstream method = %q, want GET", method)
	}
}

func TestHandleHTTPStreamRangeNotSatisfiable(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "bytes=100-200" {
			t.Errorf("Range header = %q, want bytes=100-200", r.Header.Get("Range"))
		}
		w.Header().Set("Content-Range", "bytes */50")
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
	}))
	defer upstream.Close()

	host := startTestHost(t, upstream.URL+"/song.mp3", upstream.Client())
	host.send(map[string]any{
		"id":     12,
		"method": "handle_http_stream",
		"params": map[string]any{
			"method":    "GET",
			"path":      "/v4/loadstream",
			"query":     "encodedTrack=abc&format=passthrough",
			"headers":   map[string]any{"range": " bytes=100-200 "},
			"body":      []any{},
			"params":    map[string]any{},
			"stream_id": "stream-416",
		},
	})
	status, headers, payload := readStreamBody(t, host, "stream-416")
	if status != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("status = %v, want 416", status)
	}
	if headers["Content-Range"] != "bytes */50" || headers["Accept-Ranges"] != "bytes" {
		t.Fatalf("headers = %#v", headers)
	}
	if string(payload) != "Requested range not satisfiable" {
		t.Fatalf("body = %q", payload)
	}
}

func TestHandleHTTPBufferedFallback(t *testing.T) {
	payload := []byte("buffered-payload")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		_, _ = w.Write(payload)
	}))
	defer upstream.Close()

	host := startTestHost(t, upstream.URL+"/song.mp3", upstream.Client())
	host.send(map[string]any{
		"id":     13,
		"method": "handle_http",
		"params": map[string]any{
			"method":  "GET",
			"path":    "/v4/loadstream",
			"query":   "encodedTrack=abc&format=passthrough",
			"headers": map[string]any{},
			"body":    []any{},
			"params":  map[string]any{},
		},
	})
	reply := host.waitFor("buffered reply", func(msg map[string]any) bool { return idIs(msg["id"], 13) })
	result, _ := reply["result"].(map[string]any)
	if result["status"] != float64(http.StatusOK) {
		t.Fatalf("unexpected buffered result: %#v", reply)
	}
	headers, _ := result["headers"].(map[string]any)
	if headers["Content-Type"] != "audio/mpeg" || headers["Content-Length"] != "16" {
		t.Fatalf("headers = %#v", headers)
	}
	encoded, _ := result["body"].([]any)
	if !bytes.Equal(chunkBytes(t, encoded), payload) {
		t.Fatalf("buffered body = %q, want %q", chunkBytes(t, encoded), payload)
	}

	host.server.maxBytes = 4
	host.send(map[string]any{
		"id":     14,
		"method": "handle_http",
		"params": map[string]any{
			"method":  "GET",
			"path":    "/v4/loadstream",
			"query":   "encodedTrack=abc&format=passthrough",
			"headers": map[string]any{},
			"body":    []any{},
			"params":  map[string]any{},
		},
	})
	overLimit := host.waitFor("buffered cap reply", func(msg map[string]any) bool { return idIs(msg["id"], 14) })
	limitResult, _ := overLimit["result"].(map[string]any)
	if limitResult["status"] != float64(http.StatusRequestEntityTooLarge) {
		t.Fatalf("unexpected over-cap result: %#v", overLimit)
	}
}

func TestHandleHTTPBufferedPassthroughMatchesStreamingErrors(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			w.Header().Set("Content-Range", "bytes */50")
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		http.Error(w, "upstream unavailable", http.StatusServiceUnavailable)
	}))
	defer upstream.Close()

	host := startTestHost(t, upstream.URL+"/song.mp3", upstream.Client())
	host.send(map[string]any{
		"id":     15,
		"method": "handle_http",
		"params": map[string]any{
			"method":  "GET",
			"path":    "/v4/loadstream",
			"query":   "encodedTrack=abc&format=passthrough",
			"headers": map[string]any{},
			"body":    []any{},
			"params":  map[string]any{},
		},
	})
	reply := host.waitFor("buffered upstream error", func(msg map[string]any) bool { return idIs(msg["id"], 15) })
	result, _ := reply["result"].(map[string]any)
	if result["status"] != float64(http.StatusBadGateway) {
		t.Fatalf("buffered upstream error result = %#v", result)
	}
	host.send(map[string]any{
		"id":     16,
		"method": "handle_http",
		"params": map[string]any{
			"method":  "GET",
			"path":    "/v4/loadstream",
			"query":   "encodedTrack=abc&format=passthrough",
			"headers": map[string]any{"Range": "bytes=100-200"},
			"body":    []any{},
			"params":  map[string]any{},
		},
	})
	reply = host.waitFor("buffered range error", func(msg map[string]any) bool { return idIs(msg["id"], 16) })
	result, _ = reply["result"].(map[string]any)
	if result["status"] != float64(http.StatusRequestedRangeNotSatisfiable) {
		t.Fatalf("buffered 416 result = %#v", result)
	}
	body, _ := result["body"].([]any)
	if string(chunkBytes(t, body)) != "Requested range not satisfiable" {
		t.Fatalf("buffered 416 body = %q", chunkBytes(t, body))
	}
}

type failingReader struct {
	sent bool
}

func (r *failingReader) Read(p []byte) (int, error) {
	if !r.sent {
		r.sent = true
		copy(p, "hello")
		return 5, nil
	}
	return 0, errors.New("upstream connection reset")
}

func TestStreamBodyReportsUpstreamReadError(t *testing.T) {
	var output bytes.Buffer
	server := newRPCServerIO(bytes.NewReader(nil), &output)
	server.streamChunkBytes = 1024
	server.streamBody(context.Background(), "stream-broken", &failingReader{})

	lines := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte{'\n'})
	if len(lines) != 2 {
		t.Fatalf("got %d notifications, want 2: %s", len(lines), output.String())
	}
	var chunk map[string]any
	if err := json.Unmarshal(lines[0], &chunk); err != nil {
		t.Fatal(err)
	}
	params, _ := chunk["params"].(map[string]any)
	if chunk["method"] != "http_stream_chunk" || params["stream_id"] != "stream-broken" || string(chunkBytes(t, params["data"])) != "hello" {
		t.Fatalf("unexpected chunk notification: %#v", chunk)
	}
	var streamError map[string]any
	if err := json.Unmarshal(lines[1], &streamError); err != nil {
		t.Fatal(err)
	}
	if streamError["method"] != "http_stream_error" {
		t.Fatalf("unexpected second notification: %#v", streamError)
	}
}
