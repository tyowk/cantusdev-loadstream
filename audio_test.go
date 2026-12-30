package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeHostCall struct {
	function string
	params   map[string]any
}

type fakeAudioSession struct {
	posFrames   int64
	totalFrames int64
	durationMs  int64
	gain        float64
	seekable    bool
}

type fakeAudioHost struct {
	t          *testing.T
	mu         sync.Mutex
	nextID     int
	durationMs int64
	hintExt    string
	failRead   *hostCallError
	sessions   map[string]*fakeAudioSession
	closed     map[string]bool
	reads      map[string]int
	calls      []fakeHostCall
}

func newFakeAudioHost(t *testing.T, durationMs int64) *fakeAudioHost {
	return &fakeAudioHost{
		t:          t,
		durationMs: durationMs,
		hintExt:    "mp3",
		sessions:   make(map[string]*fakeAudioSession),
		closed:     make(map[string]bool),
		reads:      make(map[string]int),
	}
}

func (f *fakeAudioHost) call(function string, params map[string]any) (any, *hostCallError) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fakeHostCall{function: function, params: params})
	switch function {
	case "audio.open":
		f.nextID++
		id := fmt.Sprintf("fake-audio-%d", f.nextID)
		totalFrames := f.durationMs * pcmFramesPerMs
		session := &fakeAudioSession{
			totalFrames: totalFrames,
			durationMs:  f.durationMs,
			gain:        1,
			seekable:    true,
			posFrames:   0,
		}
		if filters, ok := params["filters"].(map[string]any); ok {
			if volume, ok := filters["volume"].(float64); ok {
				session.gain = volume
			}
		}
		if start, ok := params["startMs"].(float64); ok && start > 0 {
			session.posFrames = int64(start) * pcmFramesPerMs
		}
		if session.posFrames > session.totalFrames {
			session.posFrames = session.totalFrames
		}
		f.sessions[id] = session
		return map[string]any{
			"id":              id,
			"sampleRate":      pcmSampleRate,
			"channels":        pcmChannels,
			"frameSamples":    pcmFramesPerMs * 20,
			"frameDurationMs": 20,
			"seekable":        session.seekable,
			"positionMs":      session.posFrames / pcmFramesPerMs,
			"endMs":           nil,
			"durationMs":      f.durationMs,
			"hintExt":         f.hintExt,
		}, nil
	case "audio.read":
		if f.failRead != nil {
			return nil, f.failRead
		}
		id, _ := params["id"].(string)
		session := f.sessions[id]
		if session == nil {
			return nil, &hostCallError{Code: "not_found", Message: "audio session not found"}
		}
		if _, ok := f.reads[id]; !ok {
			f.reads[id] = 0
		}
		f.reads[id]++
		blocks := int64(1)
		if value, ok := params["frames"].(float64); ok && value >= 1 {
			blocks = int64(value)
		}
		wanted := blocks * pcmFramesPerMs * 20
		remaining := session.totalFrames - session.posFrames
		if wanted > remaining {
			wanted = remaining
		}
		if wanted < 0 {
			wanted = 0
		}
		pcm := make([]byte, 0, wanted*pcmBlockAlign)
		for i := int64(0); i < wanted; i++ {
			frame := session.posFrames + i
			sample := int16(float64(1000+(frame%10000)) * session.gain)
			var bytes4 [4]byte
			binary.LittleEndian.PutUint16(bytes4[0:2], uint16(sample))
			binary.LittleEndian.PutUint16(bytes4[2:4], uint16(sample))
			pcm = append(pcm, bytes4[:]...)
		}
		positionMs := session.posFrames / pcmFramesPerMs
		session.posFrames += wanted
		nextMs := session.posFrames / pcmFramesPerMs
		return map[string]any{
			"format":          "s16le",
			"frames":          blocks,
			"sampleRate":      pcmSampleRate,
			"channels":        pcmChannels,
			"frameSamples":    pcmFramesPerMs * 20,
			"frameDurationMs": 20,
			"positionMs":      positionMs,
			"nextPositionMs":  nextMs,
			"eof":             session.posFrames >= session.totalFrames,
			"data":            base64.StdEncoding.EncodeToString(pcm),
			"bytes":           len(pcm),
		}, nil
	case "audio.seek":
		id, _ := params["id"].(string)
		session := f.sessions[id]
		if session == nil {
			return nil, &hostCallError{Code: "not_found", Message: "audio session not found"}
		}
		position, _ := params["positionMs"].(float64)
		session.posFrames = int64(position) * pcmFramesPerMs
		if session.posFrames > session.totalFrames {
			session.posFrames = session.totalFrames
		}
		if session.posFrames < 0 {
			session.posFrames = 0
		}
		return map[string]any{"positionMs": session.posFrames / pcmFramesPerMs}, nil
	case "audio.update":
		id, _ := params["id"].(string)
		if f.sessions[id] == nil {
			return nil, &hostCallError{Code: "not_found", Message: "audio session not found"}
		}
		return map[string]any{"id": id, "positionMs": f.sessions[id].posFrames / pcmFramesPerMs, "endMs": nil}, nil
	case "audio.close":
		id, _ := params["id"].(string)
		if f.sessions[id] == nil {
			return nil, &hostCallError{Code: "not_found", Message: "audio session not found"}
		}
		delete(f.sessions, id)
		f.closed[id] = true
		return map[string]any{"closed": true}, nil
	case "audio.list":
		return []any{}, nil
	default:
		return nil, &hostCallError{Code: "unknown_method", Message: "unknown host function `" + function + "`"}
	}
}

func (f *fakeAudioHost) findCall(function string) (fakeHostCall, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, call := range f.calls {
		if call.function == function {
			return call, true
		}
	}
	return fakeHostCall{}, false
}

func (f *fakeAudioHost) allCalls(function string) []fakeHostCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []fakeHostCall
	for _, call := range f.calls {
		if call.function == function {
			out = append(out, call)
		}
	}
	return out
}

func (f *fakeAudioHost) isClosed(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed[id]
}

func (f *fakeAudioHost) anyClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.closed) > 0
}

func waitUntil(t *testing.T, label string, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if predicate() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", label)
}

func writeJavaUTF(buf *bytes.Buffer, value string) {
	raw := []byte(value)
	_ = binary.Write(buf, binary.BigEndian, uint16(len(raw)))
	buf.Write(raw)
}

func encodeTestTrack(source string, lengthMs int64, isStream bool) string {
	var msg bytes.Buffer
	writeJavaUTF(&msg, "Test Track")
	writeJavaUTF(&msg, "Test Author")
	_ = binary.Write(&msg, binary.BigEndian, lengthMs)
	writeJavaUTF(&msg, "track-id")
	if isStream {
		msg.WriteByte(1)
	} else {
		msg.WriteByte(0)
	}
	writeJavaUTF(&msg, source)
	_ = binary.Write(&msg, binary.BigEndian, int64(0))
	header := uint32(msg.Len())
	var payload bytes.Buffer
	_ = binary.Write(&payload, binary.BigEndian, header)
	payload.Write(msg.Bytes())
	return base64.StdEncoding.EncodeToString(payload.Bytes())
}

func streamLoadStream(t *testing.T, host *testHost, id int, query string, headers map[string]any) (float64, map[string]any, []byte) {
	t.Helper()
	streamID := fmt.Sprintf("stream-%d", id)
	host.send(map[string]any{
		"id":     id,
		"method": "handle_http_stream",
		"params": map[string]any{
			"method":    "GET",
			"path":      "/v4/loadstream",
			"query":     query,
			"headers":   headers,
			"body":      []any{},
			"params":    map[string]any{},
			"stream_id": streamID,
		},
	})
	return readStreamBody(t, host, streamID)
}

func TestAudioRawStreamAppliesPositionVolumeAndFilters(t *testing.T) {
	fake := newFakeAudioHost(t, 1000)
	host := startTestHost(t, "https://example.com/unused", nil)
	host.setHostResponder(fake.call)
	track := encodeTestTrack("youtube", 1000, false)
	filters := url.QueryEscape(`{"equalizer":[{"band":0,"gain":0.25}]}`)
	query := "encodedTrack=" + url.QueryEscape(track) + "&format=raw&volume=50&position=100&filters=" + filters

	status, headers, body := streamLoadStream(t, host, 101, query, map[string]any{})
	if status != http.StatusOK {
		t.Fatalf("status = %v, want 200; headers=%#v body=%q", status, headers, body)
	}
	if headers["Content-Type"] != rawContentType || headers["Accept-Ranges"] != "bytes" {
		t.Fatalf("headers = %#v", headers)
	}
	if headers["Content-Length"] != "172800" {
		t.Fatalf("Content-Length = %v, want 172800", headers["Content-Length"])
	}
	if len(body) != 172800 {
		t.Fatalf("body length = %d, want 172800", len(body))
	}
	first := int16(binary.LittleEndian.Uint16(body[:2]))
	if first != 2900 {
		t.Fatalf("first sample = %d, want 2900 (frame 4800 scaled to 50%%)", first)
	}
	opened, ok := fake.findCall("audio.open")
	if !ok {
		t.Fatal("audio.open was not called")
	}
	filtersParam, _ := opened.params["filters"].(map[string]any)
	if filtersParam["volume"] != 0.5 {
		t.Fatalf("filters.volume = %#v, want 0.5", filtersParam["volume"])
	}
	if _, ok := filtersParam["equalizer"]; !ok {
		t.Fatalf("equalizer filter not forwarded: %#v", filtersParam)
	}
	if opened.params["startMs"] != float64(100) {
		t.Fatalf("startMs = %#v, want 100", opened.params["startMs"])
	}
	if seeks := fake.allCalls("audio.seek"); len(seeks) != 0 {
		t.Fatalf("unexpected audio.seek calls: %#v", seeks)
	}
	waitUntil(t, "audio session close", fake.anyClosed)
}

func TestAudioWavRangeAcrossHeader(t *testing.T) {
	fake := newFakeAudioHost(t, 100)
	host := startTestHost(t, "https://example.com/unused", nil)
	host.setHostResponder(fake.call)
	query := "encodedTrack=" + url.QueryEscape(encodeTestTrack("http", 100, false)) + "&format=wav"

	status, headers, body := streamLoadStream(t, host, 102, query, map[string]any{"Range": "bytes=0-49"})
	if status != http.StatusPartialContent {
		t.Fatalf("status = %v, want 206; headers=%#v body=%q", status, headers, body)
	}
	if headers["Content-Type"] != wavContentType || headers["Content-Range"] != "bytes 0-49/19244" || headers["Content-Length"] != "50" {
		t.Fatalf("headers = %#v", headers)
	}
	if len(body) != 50 || string(body[:4]) != "RIFF" || string(body[8:12]) != "WAVE" {
		t.Fatalf("unexpected WAV range body: len=%d prefix=%q", len(body), body)
	}
	if binary.LittleEndian.Uint32(body[40:44]) != 19200 {
		t.Fatalf("WAV data size = %d, want 19200", binary.LittleEndian.Uint32(body[40:44]))
	}
	expected := make([]byte, 6)
	for sampleIndex := 0; sampleIndex < 3; sampleIndex++ {
		sample := uint16(1000 + sampleIndex/2)
		binary.LittleEndian.PutUint16(expected[sampleIndex*2:sampleIndex*2+2], sample)
	}
	if !bytes.Equal(body[44:], expected) {
		t.Fatalf("PCM bytes after WAV header = %v, want %v", body[44:], expected)
	}
	waitUntil(t, "audio session close", fake.anyClosed)
}

func TestAudioRawRangeSeeksAndSkipsExactPcmOffset(t *testing.T) {
	fake := newFakeAudioHost(t, 1000)
	host := startTestHost(t, "https://example.com/unused", nil)
	host.setHostResponder(fake.call)
	query := "encodedTrack=" + url.QueryEscape(encodeTestTrack("http", 1000, false)) + "&format=raw"

	status, headers, body := streamLoadStream(t, host, 103, query, map[string]any{"Range": "bytes=193-200"})
	if status != http.StatusPartialContent {
		t.Fatalf("status = %v, want 206; headers=%#v body=%q", status, headers, body)
	}
	if headers["Content-Range"] != "bytes 193-200/192000" || headers["Content-Length"] != "8" {
		t.Fatalf("headers = %#v", headers)
	}
	seeks := fake.allCalls("audio.seek")
	if len(seeks) != 1 || seeks[0].params["positionMs"] != float64(1) {
		t.Fatalf("audio.seek calls = %#v, want one seek to 1ms", seeks)
	}
	// Frame 48 starts at byte 192 (1 ms). Mismatched range byte 193 skips 1 byte.
	expected := make([]byte, 0, 12)
	for frame := int64(48); frame < 51; frame++ {
		sample := uint16(1000 + frame%10000)
		part := make([]byte, 4)
		binary.LittleEndian.PutUint16(part[0:2], sample)
		binary.LittleEndian.PutUint16(part[2:4], sample)
		expected = append(expected, part...)
	}
	if !bytes.Equal(body, expected[1:9]) {
		t.Fatalf("range body = %v, want %v", body, expected[1:9])
	}
	waitUntil(t, "audio session close", fake.anyClosed)
}

func TestAudioRangeRulesAndUnsatisfiable(t *testing.T) {
	fake := newFakeAudioHost(t, 1000)
	host := startTestHost(t, "https://example.com/unused", nil)
	host.setHostResponder(fake.call)
	track := encodeTestTrack("http", 1000, false)

	// Malformed/multi-range headers are ignored; body position still applies.
	query := "encodedTrack=" + url.QueryEscape(track) + "&format=wav&position=100"
	status, headers, body := streamLoadStream(t, host, 104, query, map[string]any{"Range": "bytes=0-1,4-5"})
	if status != http.StatusOK {
		t.Fatalf("status = %v, want 200; headers=%#v body=%q", status, headers, body)
	}
	if _, has := headers["Content-Range"]; has {
		t.Fatalf("ignored range must not set Content-Range: %#v", headers)
	}
	if headers["Content-Length"] != "172844" || len(body) != 172844 {
		t.Fatalf("Content-Length header=%v body=%d, want 172844", headers["Content-Length"], len(body))
	}
	if len(fake.allCalls("audio.seek")) == 0 {
		t.Fatal("malformed range should still apply body position via audio.seek")
	}
	waitUntil(t, "audio session close", fake.anyClosed)

	// Satisfiable range header bytes=0- is served as a normal 200 without Content-Length.
	freshFake := newFakeAudioHost(t, 20)
	host.setHostResponder(freshFake.call)
	query = "encodedTrack=" + url.QueryEscape(track) + "&format=wav"
	status, headers, body = streamLoadStream(t, host, 105, query, map[string]any{"Range": "bytes=0-"})
	if status != http.StatusOK {
		t.Fatalf("full open range status = %v, want 200", status)
	}
	if _, has := headers["Content-Length"]; has {
		t.Fatalf("full open range must omit Content-Length: %#v", headers)
	}
	if len(body) != wavHeaderSize+20*pcmBytesPerMs {
		t.Fatalf("full open range body length = %d, want %d", len(body), wavHeaderSize+20*pcmBytesPerMs)
	}

	// Unsatisfiable range produces 416 with Content-Range */total.
	freshFake = newFakeAudioHost(t, 1000)
	host.setHostResponder(freshFake.call)
	query = "encodedTrack=" + url.QueryEscape(track) + "&format=raw"
	status, headers, body = streamLoadStream(t, host, 106, query, map[string]any{"Range": "bytes=999999-"})
	if status != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("status = %v, want 416; headers=%#v body=%q", status, headers, body)
	}
	if headers["Content-Range"] != "bytes */192000" || headers["Accept-Ranges"] != "bytes" {
		t.Fatalf("416 headers = %#v", headers)
	}
	if string(body) != "Requested range not satisfiable" {
		t.Fatalf("416 body = %q", body)
	}
	if len(freshFake.allCalls("audio.read")) != 0 {
		t.Fatal("416 response must not read PCM")
	}
}

func TestFormatsReturnsNormalizedJSON(t *testing.T) {
	fake := newFakeAudioHost(t, 1000)
	fake.hintExt = "mp3"
	host := startTestHost(t, "https://example.com/unused", nil)
	host.setHostResponder(fake.call)
	track := encodeTestTrack("youtube", 1000, false)
	query := "encodedTrack=" + url.QueryEscape(track) + "&format=formats"

	status, headers, body := streamLoadStream(t, host, 107, query, map[string]any{})
	if status != http.StatusOK {
		t.Fatalf("status = %v, want 200; body=%q", status, body)
	}
	if headers["Content-Type"] != "application/json; charset=utf-8" || headers["Content-Length"] != strconv.Itoa(len(body)) {
		t.Fatalf("headers = %#v", headers)
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("formats JSON invalid: %v (%q)", err, body)
	}
	if payload["source"] != "youtube" || payload["protocol"] != "http" || payload["format"] != "mp3" || payload["mimeType"] != "audio/mpeg" {
		t.Fatalf("formats payload = %#v", payload)
	}
	if payload["seekable"] != true || payload["byteRangeSupported"] != true || payload["itag"] != nil {
		t.Fatalf("formats capabilities = %#v", payload)
	}
	formats, _ := payload["formats"].([]any)
	if len(formats) != 1 {
		t.Fatalf("formats = %#v, want one entry", payload["formats"])
	}
	entry, _ := formats[0].(map[string]any)
	if entry["type"] != "audio" || entry["format"] != "mp3" || entry["mimeType"] != "audio/mpeg" {
		t.Fatalf("format entry = %#v", entry)
	}
	waitUntil(t, "formats session close", fake.anyClosed)
}

func TestAudioPathsFallBackOnOlderCantus(t *testing.T) {
	host := startTestHost(t, "https://example.com/unused", nil)
	track := encodeTestTrack("youtube", 1000, false)
	for index, format := range []string{"raw", "wav", "formats"} {
		query := "encodedTrack=" + url.QueryEscape(track) + "&format=" + format
		status, headers, body := streamLoadStream(t, host, 110+index, query, map[string]any{})
		if status != http.StatusNotImplemented {
			t.Fatalf("%s status = %v, want 501; headers=%#v body=%q", format, status, headers, body)
		}
		if headers["Content-Type"] != "application/json; charset=utf-8" {
			t.Fatalf("%s Content-Type = %v", format, headers["Content-Type"])
		}
		var payload map[string]string
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Fatalf("%s error body invalid: %v (%q)", format, err, body)
		}
		if payload["error"] != "pcm_unavailable" || !strings.Contains(payload["message"], "audio.*") {
			t.Fatalf("%s error payload = %#v", format, payload)
		}
	}
}

func TestAudioStreamCancelClosesHostSession(t *testing.T) {
	fake := newFakeAudioHost(t, 60_000)
	host := startTestHost(t, "https://example.com/unused", nil)
	host.setHostResponder(fake.call)
	host.server.streamChunkBytes = 16 * 1024
	query := "encodedTrack=" + url.QueryEscape(encodeTestTrack("http", 60_000, false)) + "&format=raw"
	host.send(map[string]any{
		"id":     120,
		"method": "handle_http_stream",
		"params": map[string]any{
			"method":    "GET",
			"path":      "/v4/loadstream",
			"query":     query,
			"headers":   map[string]any{},
			"body":      []any{},
			"params":    map[string]any{},
			"stream_id": "stream-cancel-audio",
		},
	})
	head := host.waitFor("audio stream head", func(msg map[string]any) bool { return idIs(msg["id"], 120) })
	result, _ := head["result"].(map[string]any)
	if result["status"] != float64(http.StatusOK) {
		t.Fatalf("unexpected head: %#v", head)
	}
	host.send(map[string]any{"method": "http_cancel", "params": map[string]any{"stream_id": "stream-cancel-audio"}})
	waitUntil(t, "cancelled audio session close", fake.anyClosed)
}

func TestAudioReadErrorReportsStreamErrorAndClosesSession(t *testing.T) {
	fake := newFakeAudioHost(t, 1000)
	fake.failRead = &hostCallError{Code: "source_error", Message: "decode failed"}
	host := startTestHost(t, "https://example.com/unused", nil)
	host.setHostResponder(fake.call)
	query := "encodedTrack=" + url.QueryEscape(encodeTestTrack("http", 1000, false)) + "&format=raw"
	host.send(map[string]any{
		"id":     121,
		"method": "handle_http_stream",
		"params": map[string]any{
			"method":    "GET",
			"path":      "/v4/loadstream",
			"query":     query,
			"headers":   map[string]any{},
			"body":      []any{},
			"params":    map[string]any{},
			"stream_id": "stream-audio-error",
		},
	})
	head := host.waitFor("audio error head", func(msg map[string]any) bool { return idIs(msg["id"], 121) })
	result, _ := head["result"].(map[string]any)
	if result["status"] != float64(http.StatusOK) {
		t.Fatalf("unexpected head: %#v", head)
	}
	streamErr := host.waitFor("audio stream error", func(msg map[string]any) bool {
		method, _ := msg["method"].(string)
		if method != "http_stream_error" {
			return false
		}
		params, _ := msg["params"].(map[string]any)
		return params["stream_id"] == "stream-audio-error"
	})
	params, _ := streamErr["params"].(map[string]any)
	if params["message"] == "" {
		t.Fatalf("stream error missing message: %#v", streamErr)
	}
	waitUntil(t, "failed audio session close", fake.anyClosed)
}

func TestHandleHTTPAudioBufferedAndCap(t *testing.T) {
	fake := newFakeAudioHost(t, 100)
	host := startTestHost(t, "https://example.com/unused", nil)
	host.setHostResponder(fake.call)
	query := "encodedTrack=" + url.QueryEscape(encodeTestTrack("http", 100, false)) + "&format=wav"
	host.send(map[string]any{
		"id":     130,
		"method": "handle_http",
		"params": map[string]any{
			"method":  "GET",
			"path":    "/v4/loadstream",
			"query":   query,
			"headers": map[string]any{},
			"body":    []any{},
			"params":  map[string]any{},
		},
	})
	reply := host.waitFor("buffered audio reply", func(msg map[string]any) bool { return idIs(msg["id"], 130) })
	result, _ := reply["result"].(map[string]any)
	if result["status"] != float64(http.StatusOK) {
		t.Fatalf("unexpected buffered audio result: %#v", reply)
	}
	headers, _ := result["headers"].(map[string]any)
	if headers["Content-Type"] != wavContentType || headers["Content-Length"] != strconv.Itoa(wavHeaderSize+100*pcmBytesPerMs) {
		t.Fatalf("headers = %#v", headers)
	}
	encoded, _ := result["body"].([]any)
	body := chunkBytes(t, encoded)
	if len(body) != wavHeaderSize+100*pcmBytesPerMs || string(body[:4]) != "RIFF" {
		t.Fatalf("unexpected buffered WAV: len=%d prefix=%q", len(body), body)
	}

	host.server.maxBytes = 128
	host.setHostResponder(fake.call)
	host.send(map[string]any{
		"id":     131,
		"method": "handle_http",
		"params": map[string]any{
			"method":  "GET",
			"path":    "/v4/loadstream",
			"query":   query,
			"headers": map[string]any{},
			"body":    []any{},
			"params":  map[string]any{},
		},
	})
	capReply := host.waitFor("buffered audio cap reply", func(msg map[string]any) bool { return idIs(msg["id"], 131) })
	capResult, _ := capReply["result"].(map[string]any)
	if capResult["status"] != float64(http.StatusRequestEntityTooLarge) {
		t.Fatalf("unexpected cap result: %#v", capReply)
	}
}

func TestParseTrackMeta(t *testing.T) {
	encoded := encodeTestTrack("youtube", 198000, false)
	meta, err := decodeTrackMeta(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if meta.SourceName != "youtube" || meta.Length != 198000 || meta.IsStream {
		t.Fatalf("unexpected track metadata: %#v", meta)
	}
	if _, err := decodeTrackMeta("not-base64!"); err == nil {
		t.Fatal("expected invalid track payload error")
	}
}

func streamLoadStreamMethod(t *testing.T, host *testHost, id int, method, query string, headers map[string]any) (float64, map[string]any, []byte) {
	t.Helper()
	streamID := fmt.Sprintf("stream-head-%d", id)
	host.send(map[string]any{
		"id":     id,
		"method": "handle_http_stream",
		"params": map[string]any{
			"method":    method,
			"path":      "/v4/loadstream",
			"query":     query,
			"headers":   headers,
			"body":      []any{},
			"params":    map[string]any{},
			"stream_id": streamID,
		},
	})
	return readStreamBody(t, host, streamID)
}

func TestAudioHeadUsesMetadataWithoutOpeningSession(t *testing.T) {
	fake := newFakeAudioHost(t, 1000)
	host := startTestHost(t, "https://example.com/unused", nil)
	host.setHostResponder(fake.call)
	track := encodeTestTrack("http", 1000, false)
	query := "encodedTrack=" + url.QueryEscape(track) + "&format=wav"

	// Full representation with body position shortening the finite WAV length.
	status, headers, body := streamLoadStreamMethod(t, host, 140, http.MethodHead,
		query+"&position=100", map[string]any{})
	if status != http.StatusOK {
		t.Fatalf("HEAD status = %v, want 200; headers=%#v body=%q", status, headers, body)
	}
	if headers["Content-Type"] != wavContentType || headers["Accept-Ranges"] != "bytes" ||
		headers["Content-Length"] != "172844" || len(body) != 0 {
		t.Fatalf("HEAD wav headers = %#v body=%q", headers, body)
	}

	// Range addresses the full representation and is independent of position.
	status, headers, body = streamLoadStreamMethod(t, host, 141, http.MethodHead,
		query+"&position=500", map[string]any{"Range": "bytes=40-99"})
	if status != http.StatusPartialContent {
		t.Fatalf("HEAD range status = %v, want 206; headers=%#v body=%q", status, headers, body)
	}
	if headers["Content-Range"] != "bytes 40-99/192044" || headers["Content-Length"] != "60" || len(body) != 0 {
		t.Fatalf("HEAD range headers = %#v body=%q", headers, body)
	}

	// Unsatisfiable range produces 416 headers only.
	status, headers, body = streamLoadStreamMethod(t, host, 142, http.MethodHead,
		query, map[string]any{"Range": "bytes=999999-"})
	if status != http.StatusRequestedRangeNotSatisfiable || headers["Content-Range"] != "bytes */192044" || len(body) != 0 {
		t.Fatalf("HEAD 416 status=%v headers=%#v body=%q", status, headers, body)
	}

	// Live/unknown duration streams expose no Content-Length or range support.
	streamTrack := encodeTestTrack("http", 0, true)
	liveQuery := "encodedTrack=" + url.QueryEscape(streamTrack) + "&format=raw"
	status, headers, body = streamLoadStreamMethod(t, host, 143, http.MethodHead, liveQuery, nil)
	if status != http.StatusOK || headers["Accept-Ranges"] != "none" || headers["Content-Type"] != rawContentType || len(body) != 0 {
		t.Fatalf("HEAD live status=%v headers=%#v body=%q", status, headers, body)
	}
	if _, has := headers["Content-Length"]; has {
		t.Fatalf("HEAD live headers must omit Content-Length: %#v", headers)
	}

	// Buffered fallback also returns headers only.
	host.send(map[string]any{
		"id":     144,
		"method": "handle_http",
		"params": map[string]any{
			"method":  http.MethodHead,
			"path":    "/v4/loadstream",
			"query":   query,
			"headers": map[string]any{},
			"body":    []any{},
			"params":  map[string]any{},
		},
	})
	reply := host.waitFor("buffered HEAD reply", func(msg map[string]any) bool { return idIs(msg["id"], 144) })
	result, _ := reply["result"].(map[string]any)
	if result["status"] != float64(http.StatusOK) || len(result["body"].([]any)) != 0 {
		t.Fatalf("buffered HEAD result = %#v", result)
	}
	if len(fake.allCalls("audio.open")) != 0 || len(fake.allCalls("audio.read")) != 0 {
		t.Fatalf("HEAD must not open or read audio sessions: %#v", fake.allCalls("audio.open"))
	}
}

func TestFormatsHeadAndItagRejection(t *testing.T) {
	fake := newFakeAudioHost(t, 1000)
	host := startTestHost(t, "https://example.com/unused", nil)
	host.setHostResponder(fake.call)
	track := encodeTestTrack("youtube", 1000, false)

	status, headers, body := streamLoadStream(t, host, 150,
		"encodedTrack="+url.QueryEscape(track)+"&format=formats", map[string]any{})
	if status != http.StatusOK {
		t.Fatalf("formats GET status = %v, body=%q", status, body)
	}
	fullLength := headers["Content-Length"]
	if fullLength == "" || fullLength != strconv.Itoa(len(body)) {
		t.Fatalf("formats GET Content-Length=%v body=%d", fullLength, len(body))
	}

	status, headHeaders, headBody := streamLoadStreamMethod(t, host, 151, http.MethodHead,
		"encodedTrack="+url.QueryEscape(track)+"&format=formats", map[string]any{})
	if status != http.StatusOK || headHeaders["Content-Length"] != fullLength || len(headBody) != 0 {
		t.Fatalf("formats HEAD status=%v headers=%#v body=%q", status, headHeaders, headBody)
	}

	status, headers, body = streamLoadStream(t, host, 152,
		"encodedTrack="+url.QueryEscape(track)+"&format=formats&itag=251", map[string]any{})
	if status != http.StatusNotImplemented {
		t.Fatalf("formats itag status = %v, want 501; body=%q", status, body)
	}
	var payload map[string]string
	if err := json.Unmarshal(body, &payload); err != nil || payload["error"] != "itag_unavailable" {
		t.Fatalf("formats itag error = %v (%q)", err, body)
	}
	if _, has := headers["Content-Range"]; has {
		t.Fatalf("unexpected headers = %#v", headers)
	}
}
