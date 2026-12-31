package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

var (
	errStreamOutput  = errors.New("stream output failed")
	errAudioTooLarge = errors.New("audio response exceeds buffered cap")
)

type audioOpenResult struct {
	ID              string `json:"id"`
	SampleRate      int    `json:"sampleRate"`
	Channels        int    `json:"channels"`
	FrameSamples    int    `json:"frameSamples"`
	FrameDurationMs int    `json:"frameDurationMs"`
	Seekable        bool   `json:"seekable"`
	PositionMs      int64  `json:"positionMs"`
	EndMs           *int64 `json:"endMs"`
	DurationMs      *int64 `json:"durationMs"`
	HintExt         string `json:"hintExt"`
}

type audioReadResult struct {
	Format         string `json:"format"`
	Frames         int    `json:"frames"`
	PositionMs     int64  `json:"positionMs"`
	NextPositionMs int64  `json:"nextPositionMs"`
	Eof            bool   `json:"eof"`
	Data           string `json:"data"`
	Bytes          int    `json:"bytes"`
}

type audioStreamPlan struct {
	sessionID string
	status    int
	headers   map[string]string
	header    []byte
	pcmSkip   int64
	pcmLimit  int64
	body      []byte
}

func audioHostUnavailable(err error) bool {
	var hostErr *hostCallError
	if !errors.As(err, &hostErr) {
		return false
	}
	switch hostErr.Code {
	case "unknown_method", "unsupported", "not_implemented":
		return true
	default:
		return false
	}
}

func audioOpenFailure(err, ctxErr error) *loadStreamFailure {
	if audioHostUnavailable(err) {
		return &loadStreamFailure{
			http.StatusNotImplemented,
			"pcm_unavailable",
			"This Cantus version does not expose the audio.* host functions required for PCM decoding. Upgrade Cantus or use format=passthrough.",
		}
	}
	var hostErr *hostCallError
	if errors.As(err, &hostErr) {
		switch hostErr.Code {
		case "forbidden":
			return &loadStreamFailure{http.StatusForbidden, "forbidden", hostErr.Error()}
		case "invalid_request":
			return &loadStreamFailure{http.StatusBadRequest, "invalid_request", hostErr.Error()}
		case "unavailable":
			return &loadStreamFailure{http.StatusServiceUnavailable, "audio_unavailable", hostErr.Error()}
		case "source_error":
			return &loadStreamFailure{http.StatusUnprocessableEntity, "unsupported_stream", "Cantus could not decode this audio source: " + hostErr.Error()}
		}
	}
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		return &loadStreamFailure{http.StatusGatewayTimeout, "source_resolution_timeout", "Cantus audio setup timed out."}
	}
	return &loadStreamFailure{http.StatusBadGateway, "upstream_failed", "Cantus could not open the decoded audio stream."}
}

func audioControlFailure(err, ctxErr error) *loadStreamFailure {
	if audioHostUnavailable(err) {
		return &loadStreamFailure{
			http.StatusNotImplemented,
			"pcm_unavailable",
			"This Cantus version does not expose the audio.* host functions required for PCM decoding. Upgrade Cantus or use format=passthrough.",
		}
	}
	var hostErr *hostCallError
	if errors.As(err, &hostErr) {
		switch hostErr.Code {
		case "forbidden":
			return &loadStreamFailure{http.StatusForbidden, "forbidden", hostErr.Error()}
		case "invalid_request":
			return &loadStreamFailure{http.StatusBadRequest, "invalid_request", hostErr.Error()}
		case "not_found":
			return &loadStreamFailure{http.StatusBadGateway, "audio_session_lost", "The Cantus audio session was released."}
		case "unavailable":
			return &loadStreamFailure{http.StatusServiceUnavailable, "audio_unavailable", hostErr.Error()}
		case "source_error":
			return &loadStreamFailure{http.StatusUnprocessableEntity, "unsupported_stream", "Cantus could not seek this audio source: " + hostErr.Error()}
		}
	}
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		return &loadStreamFailure{http.StatusGatewayTimeout, "source_resolution_timeout", "Cantus audio setup timed out."}
	}
	return &loadStreamFailure{http.StatusBadGateway, "upstream_failed", "Cantus could not prepare the decoded audio stream."}
}

func buildAudioFilters(input loadStreamInput) map[string]any {
	filters := make(map[string]any, len(input.filters)+1)
	for key, value := range input.filters {
		filters[key] = value
	}
	if input.volume != 100 || filters["volume"] == nil {
		filters["volume"] = input.volume / 100
	}
	return filters
}

func (s *rpcServer) closeAudioSession(id string) {
	if id == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = s.hostCall(ctx, "audio.close", map[string]any{"id": id})
}

type trackMeta struct {
	Length     int64
	IsStream   bool
	SourceName string
	URI        string
}

func decodeTrackMeta(encoded string) (trackMeta, error) {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil {
		return trackMeta{}, err
	}
	if len(raw) < 4 {
		return trackMeta{}, errors.New("truncated track payload")
	}
	header := binary.BigEndian.Uint32(raw[:4])
	flags := header >> 30
	size := int(header & 0x3fffffff)
	if size == 0 || size > len(raw)-4 {
		return trackMeta{}, errors.New("invalid track payload size")
	}
	buf := raw[4 : 4+size]
	readU8 := func() (uint8, error) {
		if len(buf) < 1 {
			return 0, errors.New("truncated track payload")
		}
		value := buf[0]
		buf = buf[1:]
		return value, nil
	}
	readI64 := func() (int64, error) {
		if len(buf) < 8 {
			return 0, errors.New("truncated track payload")
		}
		value := int64(binary.BigEndian.Uint64(buf[:8]))
		buf = buf[8:]
		return value, nil
	}
	readText := func() (string, error) {
		if len(buf) < 2 {
			return "", errors.New("truncated track payload")
		}
		length := int(binary.BigEndian.Uint16(buf[:2]))
		buf = buf[2:]
		if length > len(buf) {
			return "", errors.New("truncated track payload")
		}
		value, err := decodeModifiedUTF8(buf[:length])
		buf = buf[length:]
		return value, err
	}
	readNullable := func() error {
		exists, err := readU8()
		if err != nil {
			return err
		}
		if exists != 0 {
			_, err = readText()
		}
		return err
	}
	version := uint8(1)
	if flags&1 != 0 {
		version, err = readU8()
		if err != nil {
			return trackMeta{}, err
		}
	}
	if version == 0 || version > 3 {
		return trackMeta{}, errors.New("unsupported track version")
	}
	if _, err = readText(); err != nil {
		return trackMeta{}, err
	}
	if _, err = readText(); err != nil {
		return trackMeta{}, err
	}
	length, err := readI64()
	if err != nil {
		return trackMeta{}, err
	}
	if _, err = readText(); err != nil {
		return trackMeta{}, err
	}
	streamFlag, err := readU8()
	if err != nil {
		return trackMeta{}, err
	}
	meta := trackMeta{Length: length, IsStream: streamFlag != 0}
	if version >= 2 {
		exists, readErr := readU8()
		if readErr != nil {
			return trackMeta{}, readErr
		}
		if exists != 0 {
			uri, textErr := readText()
			if textErr != nil {
				return trackMeta{}, textErr
			}
			meta.URI = uri
		}
	}
	if version >= 3 {
		if err = readNullable(); err != nil {
			return trackMeta{}, err
		}
		if err = readNullable(); err != nil {
			return trackMeta{}, err
		}
	}
	meta.SourceName, err = readText()
	if err != nil {
		return trackMeta{}, err
	}
	return meta, nil
}

func decodeModifiedUTF8(data []byte) (string, error) {
	if utf8.Valid(data) {
		return string(data), nil
	}
	units := make([]uint16, 0, len(data))
	for i := 0; i < len(data); {
		b0 := data[i]
		if b0 < 0x80 {
			units = append(units, uint16(b0))
			i++
		} else if b0&0xe0 == 0xc0 {
			if i+1 >= len(data) || data[i+1]&0xc0 != 0x80 {
				return "", errors.New("invalid modified UTF-8")
			}
			units = append(units, uint16(b0&0x1f)<<6|uint16(data[i+1]&0x3f))
			i += 2
		} else if b0&0xf0 == 0xe0 {
			if i+2 >= len(data) || data[i+1]&0xc0 != 0x80 || data[i+2]&0xc0 != 0x80 {
				return "", errors.New("invalid modified UTF-8")
			}
			units = append(units, uint16(b0&0x0f)<<12|uint16(data[i+1]&0x3f)<<6|uint16(data[i+2]&0x3f))
			i += 3
		} else {
			return "", errors.New("invalid modified UTF-8")
		}
	}
	return string(utf16.Decode(units)), nil
}

type byteRangeKind int

const (
	rangeNone byteRangeKind = iota
	rangeIgnore
	rangeActive
	rangeUnsat
)

type parsedByteRange struct {
	kind  byteRangeKind
	start int64
	end   int64
}

func parseSingleByteRange(header string, totalSize int64) parsedByteRange {
	header = strings.TrimSpace(header)
	if header == "" {
		return parsedByteRange{kind: rangeNone}
	}
	if len(header) > 256 || !strings.HasPrefix(strings.ToLower(header), "bytes=") || strings.Contains(header, ",") {
		return parsedByteRange{kind: rangeIgnore}
	}
	rest := header[len("bytes="):]
	if strings.Count(rest, "-") != 1 {
		return parsedByteRange{kind: rangeIgnore}
	}
	parts := strings.SplitN(rest, "-", 2)
	first, last := parts[0], parts[1]
	if first == "" && last == "" {
		return parsedByteRange{kind: rangeIgnore}
	}
	if totalSize <= 0 {
		return parsedByteRange{kind: rangeUnsat}
	}
	if first == "" {
		suffixLength, err := strconv.ParseInt(last, 10, 64)
		if err != nil {
			return parsedByteRange{kind: rangeIgnore}
		}
		if suffixLength <= 0 {
			return parsedByteRange{kind: rangeUnsat}
		}
		start := totalSize - suffixLength
		if start < 0 {
			start = 0
		}
		return parsedByteRange{kind: rangeActive, start: start, end: totalSize - 1}
	}
	start, err := strconv.ParseInt(first, 10, 64)
	if err != nil {
		return parsedByteRange{kind: rangeIgnore}
	}
	requestedEnd := totalSize - 1
	if last != "" {
		requestedEnd, err = strconv.ParseInt(last, 10, 64)
		if err != nil {
			return parsedByteRange{kind: rangeIgnore}
		}
	}
	if start < 0 || requestedEnd < 0 {
		return parsedByteRange{kind: rangeIgnore}
	}
	if start >= totalSize || requestedEnd < start {
		return parsedByteRange{kind: rangeUnsat}
	}
	if requestedEnd >= totalSize {
		requestedEnd = totalSize - 1
	}
	return parsedByteRange{kind: rangeActive, start: start, end: requestedEnd}
}

func createWavHeader(totalAudioBytes *int64) ([]byte, error) {
	dataSize := int64(0x7ffffff0)
	if totalAudioBytes != nil {
		dataSize = *totalAudioBytes
	}
	if dataSize < 0 || dataSize > maxWavDataSize {
		return nil, errors.New("WAV audio data exceeds the RIFF/WAVE size limit")
	}
	header := make([]byte, wavHeaderSize)
	copy(header[0:4], "RIFF")
	binary.LittleEndian.PutUint32(header[4:8], uint32(dataSize+36))
	copy(header[8:12], "WAVE")
	copy(header[12:16], "fmt ")
	binary.LittleEndian.PutUint32(header[16:20], 16)
	binary.LittleEndian.PutUint16(header[20:22], 1)
	binary.LittleEndian.PutUint16(header[22:24], pcmChannels)
	binary.LittleEndian.PutUint32(header[24:28], pcmSampleRate)
	binary.LittleEndian.PutUint32(header[28:32], pcmBytesPerMs*1000)
	binary.LittleEndian.PutUint16(header[32:34], pcmBlockAlign)
	binary.LittleEndian.PutUint16(header[34:36], 16)
	copy(header[36:40], "data")
	binary.LittleEndian.PutUint32(header[40:44], uint32(dataSize))
	return header, nil
}

func (s *rpcServer) prepareAudioPlan(ctx context.Context, params map[string]any, input loadStreamInput) (*audioStreamPlan, *loadStreamFailure) {
	if input.itag != 0 {
		return nil, &loadStreamFailure{http.StatusNotImplemented, "itag_unavailable",
			"Cantus loadstream cannot select a specific source itag."}
	}
	meta, _ := decodeTrackMeta(input.encodedTrack)
	rangeHeader := strings.TrimSpace(requestHeader(params, "Range"))
	potentialRange := rangeHeader != ""
	startMs := int64(math.Floor(input.position))
	if startMs < 0 {
		startMs = 0
	}
	openParams := map[string]any{"track": input.encodedTrack}
	filters := buildAudioFilters(input)
	if len(filters) > 0 {
		openParams["filters"] = filters
	}
	openedWithStart := false
	if !potentialRange && startMs > 0 {
		openParams["startMs"] = startMs
		openedWithStart = true
	}
	raw, err := s.hostCall(ctx, "audio.open", openParams)
	if err != nil {
		return nil, audioOpenFailure(err, ctx.Err())
	}
	var opened audioOpenResult
	if err := json.Unmarshal(raw, &opened); err != nil || opened.ID == "" {
		if err != nil {
			return nil, &loadStreamFailure{http.StatusBadGateway, "invalid_audio_response", fmt.Sprintf("invalid audio.open response: %v", err)}
		}
		return nil, &loadStreamFailure{http.StatusBadGateway, "invalid_audio_response", "Cantus returned an audio session without an id."}
	}
	fail := func(failure *loadStreamFailure) (*audioStreamPlan, *loadStreamFailure) {
		s.closeAudioSession(opened.ID)
		return nil, failure
	}
	if opened.SampleRate != pcmSampleRate || opened.Channels != pcmChannels {
		return fail(&loadStreamFailure{http.StatusBadGateway, "invalid_audio_response",
			fmt.Sprintf("Cantus returned %d Hz/%d-channel audio; loadstream requires 48000 Hz stereo PCM.", opened.SampleRate, opened.Channels)})
	}
	isWav := input.format == "wav"
	durationFinite := opened.DurationMs != nil && *opened.DurationMs > 0
	isLive := !durationFinite || meta.IsStream
	var totalFrames, fullTrackPcmBytes, fullFileSize int64
	if !isLive {
		durationMs := *opened.DurationMs
		if durationMs > math.MaxInt64/pcmFramesPerMs {
			return fail(&loadStreamFailure{http.StatusRequestEntityTooLarge, "audio_too_large", "The generated audio representation exceeds the supported size."})
		}
		totalFrames = durationMs * pcmFramesPerMs
		if totalFrames > math.MaxInt64/pcmBlockAlign {
			return fail(&loadStreamFailure{http.StatusRequestEntityTooLarge, "audio_too_large", "The generated audio representation exceeds the supported size."})
		}
		fullTrackPcmBytes = totalFrames * pcmBlockAlign
		if isWav && fullTrackPcmBytes > maxWavDataSize {
			return fail(&loadStreamFailure{http.StatusRequestEntityTooLarge, "audio_too_large", "The generated audio representation exceeds the supported size."})
		}
		fullFileSize = fullTrackPcmBytes
		if isWav {
			fullFileSize += wavHeaderSize
		}
	}

	parsedRange := parsedByteRange{kind: rangeNone}
	fullOpenRange := false
	if !isLive {
		parsedRange = parseSingleByteRange(rangeHeader, fullFileSize)
		if parsedRange.kind == rangeUnsat {
			s.closeAudioSession(opened.ID)
			return &audioStreamPlan{
				status: http.StatusRequestedRangeNotSatisfiable,
				headers: addCORS(map[string]string{
					"Content-Range": fmt.Sprintf("bytes */%d", fullFileSize),
					"Accept-Ranges": "bytes",
					"Content-Type":  "text/plain; charset=utf-8",
				}),
				body: []byte("Requested range not satisfiable"),
			}, nil
		}
		if parsedRange.kind == rangeActive && strings.EqualFold(rangeHeader, "bytes=0-") {
			fullOpenRange = true
		}
	}
	var activeRange *parsedByteRange
	if !isLive && parsedRange.kind == rangeActive && !fullOpenRange {
		activeRange = &parsedRange
	}

	var baseFrame, totalPcmBytes, totalFileSize int64
	var rangeHeaderBytes []byte
	pcmByteOffset := int64(0)
	pcmLimit := int64(-1)
	seekMs := int64(-1)
	pcmSkip := int64(0)

	if isLive {
		pcmLimit = -1
		seekMs = startMs
	} else {
		if activeRange == nil && !fullOpenRange {
			requestedFrame := int64(math.Floor(input.position * pcmFramesPerMs))
			if requestedFrame < 0 {
				requestedFrame = 0
			}
			if requestedFrame > totalFrames {
				requestedFrame = totalFrames
			}
			baseFrame = requestedFrame
		}
		totalPcmBytes = fullTrackPcmBytes - baseFrame*pcmBlockAlign
		totalFileSize = totalPcmBytes
		if isWav {
			totalFileSize += wavHeaderSize
		}
		if activeRange != nil {
			rangeLength := activeRange.end - activeRange.start + 1
			pcmBytesToSend := rangeLength
			if isWav {
				fullHeader, headerErr := createWavHeader(&fullTrackPcmBytes)
				if headerErr != nil {
					return fail(&loadStreamFailure{http.StatusRequestEntityTooLarge, "audio_too_large", "The generated audio representation exceeds the supported size."})
				}
				if activeRange.start < wavHeaderSize {
					headerEnd := activeRange.end + 1
					if headerEnd > wavHeaderSize {
						headerEnd = wavHeaderSize
					}
					rangeHeaderBytes = append([]byte(nil), fullHeader[activeRange.start:headerEnd]...)
					pcmBytesToSend -= int64(len(rangeHeaderBytes))
					pcmByteOffset = 0
				} else {
					pcmByteOffset = activeRange.start - wavHeaderSize
				}
			} else {
				pcmByteOffset = activeRange.start
			}
			if pcmBytesToSend < 0 {
				pcmBytesToSend = 0
			}
			pcmLimit = pcmBytesToSend
			if pcmLimit > 0 {
				seekMs = pcmByteOffset / pcmBytesPerMs
				pcmSkip = pcmByteOffset % pcmBytesPerMs
			}
		} else {
			if isWav {
				header, headerErr := createWavHeader(&totalPcmBytes)
				if headerErr != nil {
					return fail(&loadStreamFailure{http.StatusRequestEntityTooLarge, "audio_too_large", "The generated audio representation exceeds the supported size."})
				}
				rangeHeaderBytes = header
			}
			pcmLimit = totalPcmBytes
			if pcmLimit > 0 && baseFrame > 0 {
				seekMs = baseFrame / pcmFramesPerMs
			}
		}
	}

	if isLive && isWav {
		header, headerErr := createWavHeader(nil)
		if headerErr != nil {
			return fail(&loadStreamFailure{http.StatusRequestEntityTooLarge, "audio_too_large", "The generated audio representation exceeds the supported size."})
		}
		rangeHeaderBytes = header
	}

	if seekMs > 0 {
		alreadyThere := openedWithStart && activeRange == nil && !fullOpenRange && seekMs == startMs
		if !alreadyThere {
			if _, err := s.hostCall(ctx, "audio.seek", map[string]any{"id": opened.ID, "positionMs": seekMs}); err != nil {
				return fail(audioControlFailure(err, ctx.Err()))
			}
		}
	}

	status := http.StatusOK
	acceptRanges := "bytes"
	if isLive {
		acceptRanges = "none"
	}
	headers := addCORS(map[string]string{
		"Content-Type":  rawContentType,
		"Accept-Ranges": acceptRanges,
	})
	if isWav {
		headers["Content-Type"] = wavContentType
	}
	if activeRange != nil {
		status = http.StatusPartialContent
		headers["Content-Range"] = fmt.Sprintf("bytes %d-%d/%d", activeRange.start, activeRange.end, fullFileSize)
		headers["Content-Length"] = strconv.FormatInt(activeRange.end-activeRange.start+1, 10)
	} else if !isLive && !fullOpenRange {
		headers["Content-Length"] = strconv.FormatInt(totalFileSize, 10)
	}
	return &audioStreamPlan{
		sessionID: opened.ID,
		status:    status,
		headers:   headers,
		header:    rangeHeaderBytes,
		pcmSkip:   pcmSkip,
		pcmLimit:  pcmLimit,
	}, nil
}

func (s *rpcServer) pumpAudio(ctx context.Context, plan *audioStreamPlan, emit func([]byte) error) error {
	if len(plan.header) > 0 {
		if err := emit(plan.header); err != nil {
			return fmt.Errorf("%w: %w", errStreamOutput, err)
		}
	}
	remaining := plan.pcmLimit
	if remaining == 0 {
		return nil
	}
	skip := plan.pcmSkip
	blockBytes := int64(pcmFramesPerMs * 20 * pcmBlockAlign)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if remaining >= 0 && remaining == 0 {
			return nil
		}
		frames := audioReadMaxFrames
		if remaining >= 0 {
			needed := remaining + skip
			wanted := (needed + blockBytes - 1) / blockBytes
			if wanted < 1 {
				wanted = 1
			}
			if wanted > int64(audioReadMaxFrames) {
				wanted = audioReadMaxFrames
			}
			frames = int(wanted)
		}
		raw, err := s.hostCall(ctx, "audio.read", map[string]any{
			"id":     plan.sessionID,
			"frames": frames,
			"format": "s16le",
		})
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("audio read failed: %w", err)
		}
		var read audioReadResult
		if err := json.Unmarshal(raw, &read); err != nil {
			return fmt.Errorf("invalid audio.read response: %w", err)
		}
		chunk, err := base64.StdEncoding.DecodeString(read.Data)
		if err != nil {
			return fmt.Errorf("invalid audio.read PCM data: %w", err)
		}
		if len(chunk) == 0 && !read.Eof {
			return errors.New("audio.read returned no data before EOF")
		}
		if skip > 0 {
			if skip >= int64(len(chunk)) {
				skip -= int64(len(chunk))
				chunk = nil
			} else {
				chunk = chunk[skip:]
				skip = 0
			}
		}
		if remaining >= 0 && int64(len(chunk)) > remaining {
			chunk = chunk[:remaining]
		}
		if len(chunk) > 0 {
			if err := emit(chunk); err != nil {
				return fmt.Errorf("%w: %w", errStreamOutput, err)
			}
			if remaining >= 0 {
				remaining -= int64(len(chunk))
			}
		}
		if remaining == 0 || read.Eof {
			return nil
		}
	}
}

func (s *rpcServer) buildFormatsPayload(ctx context.Context, input loadStreamInput) (map[string]any, *loadStreamFailure) {
	if input.itag != 0 {
		return nil, &loadStreamFailure{http.StatusNotImplemented, "itag_unavailable",
			"Cantus loadstream cannot select a specific source itag."}
	}
	raw, err := s.hostCall(ctx, "audio.open", map[string]any{"track": input.encodedTrack})
	if err != nil {
		return nil, audioOpenFailure(err, ctx.Err())
	}
	var opened audioOpenResult
	if err := json.Unmarshal(raw, &opened); err != nil || opened.ID == "" {
		if err != nil {
			return nil, &loadStreamFailure{http.StatusBadGateway, "invalid_audio_response", fmt.Sprintf("invalid audio.open response: %v", err)}
		}
		return nil, &loadStreamFailure{http.StatusBadGateway, "invalid_audio_response", "Cantus returned an audio session without an id."}
	}
	defer s.closeAudioSession(opened.ID)
	meta, _ := decodeTrackMeta(input.encodedTrack)
	hint := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(opened.HintExt)), ".")
	if hint == "" {
		if index := strings.LastIndex(meta.URI, "."); index >= 0 && index+1 < len(meta.URI) {
			hint = strings.ToLower(strings.TrimSpace(meta.URI[index+1:]))
		}
	}
	var formatValue any
	if hint != "" {
		formatValue = hint
	}
	mimeType := contentTypeFromExtension(hint)
	if hint == "" {
		mimeType = "application/octet-stream"
	}
	source := meta.SourceName
	if source == "" {
		source = "cantus"
	}
	protocol := "http"
	if strings.HasPrefix(strings.ToLower(meta.URI), "file:") {
		protocol = "file"
	}
	durationFinite := opened.DurationMs != nil && *opened.DurationMs > 0
	seekable := opened.Seekable && durationFinite && !meta.IsStream
	entry := map[string]any{
		"itag":          nil,
		"type":          "audio",
		"format":        formatValue,
		"codec":         nil,
		"mimeType":      mimeType,
		"bitrate":       nil,
		"quality":       nil,
		"width":         nil,
		"height":        nil,
		"fps":           nil,
		"contentLength": nil,
	}
	return map[string]any{
		"source":             source,
		"protocol":           protocol,
		"format":             formatValue,
		"mimeType":           mimeType,
		"itag":               nil,
		"seekable":           seekable,
		"byteRangeSupported": seekable,
		"formats":            []any{entry},
	}, nil
}

func (s *rpcServer) handleFormatsHTTP(ctx context.Context, input loadStreamInput, head bool) (map[string]any, error) {
	payload, failure := s.buildFormatsPayload(ctx, input)
	if failure != nil {
		if head {
			return headFailureResult(failure), nil
		}
		return httpResult(failure.status, failure.code, failure.message), nil
	}
	body, err := json.Marshal(payload)
	if err != nil {
		failure := &loadStreamFailure{http.StatusInternalServerError, "internal_error", "Could not encode format metadata."}
		if head {
			return headFailureResult(failure), nil
		}
		return httpResult(failure.status, failure.code, failure.message), nil
	}
	if int64(len(body)) > s.maxBytes {
		failure := &loadStreamFailure{http.StatusRequestEntityTooLarge, "response_too_large", "The formats response exceeds the buffered plugin response cap."}
		if head {
			return headFailureResult(failure), nil
		}
		return httpResult(failure.status, failure.code, failure.message), nil
	}
	responseBody := body
	if head {
		responseBody = nil
	}
	return map[string]any{
		"status": http.StatusOK,
		"headers": addCORS(map[string]string{
			"Content-Type":   "application/json; charset=utf-8",
			"Content-Length": strconv.Itoa(len(body)),
		}),
		"body": byteArray(responseBody),
	}, nil
}

func (s *rpcServer) handleFormatsStream(ctx context.Context, id json.RawMessage, streamID string, input loadStreamInput, head bool) {
	payload, failure := s.buildFormatsPayload(ctx, input)
	if failure != nil {
		if head {
			s.streamHeadFailure(id, streamID, failure)
		} else {
			s.streamFailure(id, streamID, failure)
		}
		return
	}
	body, err := json.Marshal(payload)
	if err != nil {
		s.streamMethodFailure(id, streamID, head, &loadStreamFailure{http.StatusInternalServerError, "internal_error", "Could not encode format metadata."})
		return
	}
	s.reply(id, map[string]any{
		"status": http.StatusOK,
		"headers": addCORS(map[string]string{
			"Content-Type":   "application/json; charset=utf-8",
			"Content-Length": strconv.Itoa(len(body)),
		}),
	}, nil)
	if head {
		s.sendStreamEnd(streamID)
		return
	}
	s.writeStreamBytes(streamID, body)
}

func (s *rpcServer) handleAudioHTTP(ctx context.Context, params map[string]any, input loadStreamInput) (map[string]any, error) {
	plan, failure := s.prepareAudioPlan(ctx, params, input)
	if failure != nil {
		return httpResult(failure.status, failure.code, failure.message), nil
	}
	if plan.body != nil {
		headers := copyHeaders(plan.headers)
		headers["Content-Length"] = strconv.Itoa(len(plan.body))
		return map[string]any{"status": plan.status, "headers": headers, "body": byteArray(plan.body)}, nil
	}
	defer s.closeAudioSession(plan.sessionID)
	var out bytes.Buffer
	err := s.pumpAudio(ctx, plan, func(chunk []byte) error {
		if int64(out.Len())+int64(len(chunk)) > s.maxBytes {
			return errAudioTooLarge
		}
		_, writeErr := out.Write(chunk)
		return writeErr
	})
	if err != nil {
		if errors.Is(err, errAudioTooLarge) {
			return httpResult(http.StatusRequestEntityTooLarge, "response_too_large",
				"The decoded audio response exceeds the buffered plugin's response-body cap. Use a streaming-capable Cantus or request a smaller byte range."), nil
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return httpResult(http.StatusGatewayTimeout, "audio_timeout", "Cantus audio streaming timed out."), nil
		}
		return httpResult(http.StatusBadGateway, "upstream_failed", "Cantus could not read the decoded audio stream."), nil
	}
	headers := copyHeaders(plan.headers)
	headers["Content-Length"] = strconv.Itoa(out.Len())
	return map[string]any{"status": plan.status, "headers": headers, "body": byteArray(out.Bytes())}, nil
}

func (s *rpcServer) handleAudioStream(ctx context.Context, id json.RawMessage, streamID string, params map[string]any, input loadStreamInput) {
	plan, failure := s.prepareAudioPlan(ctx, params, input)
	if failure != nil {
		s.streamFailure(id, streamID, failure)
		return
	}
	if plan.body != nil {
		s.reply(id, map[string]any{"status": plan.status, "headers": plan.headers}, nil)
		s.writeStreamBytes(streamID, plan.body)
		return
	}
	defer s.closeAudioSession(plan.sessionID)
	s.reply(id, map[string]any{"status": plan.status, "headers": plan.headers}, nil)
	err := s.pumpAudio(ctx, plan, func(chunk []byte) error {
		if err := s.sendStreamChunk(streamID, chunk); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, errStreamOutput) {
			return
		}
		s.sendStreamError(streamID, "The decoded audio stream ended unexpectedly.")
		return
	}
	if ctx.Err() == nil {
		s.sendStreamEnd(streamID)
	}
}

func headFailureResult(failure *loadStreamFailure) map[string]any {
	body, _ := json.Marshal(map[string]string{"error": failure.code, "message": failure.message})
	return map[string]any{
		"status": failure.status,
		"headers": addCORS(map[string]string{
			"Content-Type":   "application/json; charset=utf-8",
			"Content-Length": strconv.Itoa(len(body)),
		}),
		"body": byteArray(nil),
	}
}

func buildAudioHeadResponse(input loadStreamInput, params map[string]any) (map[string]any, *loadStreamFailure) {
	if input.itag != 0 {
		return nil, &loadStreamFailure{http.StatusNotImplemented, "itag_unavailable",
			"Cantus loadstream cannot select a specific source itag."}
	}
	meta, err := decodeTrackMeta(input.encodedTrack)
	if err != nil {
		return nil, &loadStreamFailure{http.StatusBadRequest, "invalid_request", "encodedTrack is invalid."}
	}
	isWav := input.format == "wav"
	isLive := meta.IsStream || meta.Length <= 0
	headers := addCORS(map[string]string{
		"Content-Type":  rawContentType,
		"Accept-Ranges": "bytes",
	})
	if isWav {
		headers["Content-Type"] = wavContentType
	}
	status := http.StatusOK
	if isLive {
		headers["Accept-Ranges"] = "none"
		return map[string]any{"status": status, "headers": headers}, nil
	}
	durationMs := meta.Length
	if durationMs > math.MaxInt64/pcmFramesPerMs {
		return nil, &loadStreamFailure{http.StatusRequestEntityTooLarge, "audio_too_large", "The generated audio representation exceeds the supported size."}
	}
	totalFrames := durationMs * pcmFramesPerMs
	if totalFrames > math.MaxInt64/pcmBlockAlign {
		return nil, &loadStreamFailure{http.StatusRequestEntityTooLarge, "audio_too_large", "The generated audio representation exceeds the supported size."}
	}
	fullTrackPcmBytes := totalFrames * pcmBlockAlign
	if isWav && fullTrackPcmBytes > maxWavDataSize {
		return nil, &loadStreamFailure{http.StatusRequestEntityTooLarge, "audio_too_large", "The generated audio representation exceeds the supported size."}
	}
	fullFileSize := fullTrackPcmBytes
	if isWav {
		fullFileSize += wavHeaderSize
	}
	rangeHeader := strings.TrimSpace(requestHeader(params, "Range"))
	parsedRange := parseSingleByteRange(rangeHeader, fullFileSize)
	if parsedRange.kind == rangeUnsat {
		return map[string]any{
			"status": http.StatusRequestedRangeNotSatisfiable,
			"headers": addCORS(map[string]string{
				"Content-Range": fmt.Sprintf("bytes */%d", fullFileSize),
				"Accept-Ranges": "bytes",
				"Content-Type":  "text/plain; charset=utf-8",
			}),
		}, nil
	}
	fullOpenRange := parsedRange.kind == rangeActive && strings.EqualFold(rangeHeader, "bytes=0-")
	activeRange := parsedRange.kind == rangeActive && !fullOpenRange
	if activeRange {
		status = http.StatusPartialContent
		headers["Content-Range"] = fmt.Sprintf("bytes %d-%d/%d", parsedRange.start, parsedRange.end, fullFileSize)
		headers["Content-Length"] = strconv.FormatInt(parsedRange.end-parsedRange.start+1, 10)
		return map[string]any{"status": status, "headers": headers}, nil
	}
	if !fullOpenRange {
		requestedFrame := int64(math.Floor(input.position * pcmFramesPerMs))
		if requestedFrame < 0 {
			requestedFrame = 0
		}
		if requestedFrame > totalFrames {
			requestedFrame = totalFrames
		}
		totalPcmBytes := fullTrackPcmBytes - requestedFrame*pcmBlockAlign
		totalFileSize := totalPcmBytes
		if isWav {
			totalFileSize += wavHeaderSize
		}
		headers["Content-Length"] = strconv.FormatInt(totalFileSize, 10)
	}
	return map[string]any{"status": status, "headers": headers}, nil
}

func (s *rpcServer) handleHeadHTTP(ctx context.Context, params map[string]any, input loadStreamInput) (map[string]any, error) {
	switch input.format {
	case "passthrough":
		return s.handlePassthroughHTTP(ctx, params, input)
	case "formats":
		return s.handleFormatsHTTP(ctx, input, true)
	default:
		result, failure := buildAudioHeadResponse(input, params)
		if failure != nil {
			return headFailureResult(failure), nil
		}
		result["body"] = byteArray(nil)
		return result, nil
	}
}

func (s *rpcServer) handleAudioHeadStream(id json.RawMessage, streamID string, params map[string]any, input loadStreamInput) {
	result, failure := buildAudioHeadResponse(input, params)
	if failure != nil {
		s.streamHeadFailure(id, streamID, failure)
		return
	}
	s.reply(id, map[string]any{"status": result["status"], "headers": result["headers"]}, nil)
	s.sendStreamEnd(streamID)
}

func copyHeaders(headers map[string]string) map[string]string {
	out := make(map[string]string, len(headers)+1)
	for key, value := range headers {
		out[key] = value
	}
	return out
}
