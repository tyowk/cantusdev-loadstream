package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"testing"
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
		{"invalid filters", "encodedTrack=abc&filters=not-json"},
		{"null filters", "encodedTrack=abc&filters=null"},
		{"unknown format", "encodedTrack=abc&format=unknown"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseLoadStreamInput("GET", tt.query, nil, "raw"); err == nil {
				t.Fatal("expected request validation error")
			}
		})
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
