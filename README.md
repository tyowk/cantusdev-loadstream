# cantus-loadstream

A Go, plugin-only compatibility shim for Cantus that exposes the NodeLink-style `GET/HEAD/POST/OPTIONS /v4/loadstream` request shape.

## Compatibility status

`cantus-loadstream` has two rendering paths:

- **Decoded PCM path** (`format=raw`, `format=wav`, and `format=formats`) uses Cantus' `audio.open` / `audio.read` / `audio.seek` / `audio.close` host functions. Cantus performs source resolution, decoding, resampling to 48 kHz stereo, volume, and Lavalink-style filters (including DSP plugin filters registered on the host). On Cantus versions without those host functions, these formats return an explicit HTTP 501 with `error: "pcm_unavailable"`; they never mislabel compressed bytes as PCM.
- **Source passthrough path** (`format=passthrough`, aliases `original` and `source`) uses `sources.open_stream` and returns the original source bytes. This works on older Cantus versions and includes streaming responses when the host supports streaming root routes (commit `07d3ba9` and later). Older Cantus versions fall back to buffered `handle_http`, capped at roughly 4 MiB of source bytes.

Plugin protocol version `1` is preserved. The plugin resolves tracks through Cantus' shared source registry, so install and enable a suitable source plugin such as [cantus-yt](https://github.com/CantusDev/cantus-yt) or [cantus-src](https://github.com/CantusDev/cantus-src). It does not implement those providers itself.

### Formats

- `raw` (default): 48 kHz, stereo, signed 16-bit little-endian PCM. Responses use `Content-Type: audio/l16;rate=48000;channels=2`, `Accept-Ranges: bytes` when the duration is known, and `Content-Length` for finite, non-open-ended requests.
- `wav`: the same PCM wrapped in a 44-byte RIFF/WAVE header with `Content-Type: audio/wav`.
- `passthrough` (aliases `original`, `source`): the original source stream with no decoding.
- `formats` (also `formats=true` / `listFormats=true`): normalized JSON metadata with `source`, `protocol`, `format`, `mimeType`, `itag`, `seekable`, `byteRangeSupported`, and a `formats` array. This path uses the Cantus audio host to probe duration and seekability.

The decoded path supports:

- `volume` from 0 to 1000 percent (`100` is unity gain), translated to Cantus' gain filter.
- `position` (or legacy `t`) in milliseconds, applied through the decoder seek path unless a valid HTTP `Range` addresses the full representation.
- `filters` as a JSON object or JSON-object string, forwarded to Cantus' filter chain (`volume`, `equalizer`, `karaoke`, `timescale`, `tremolo`, `vibrato`, `distortion`, `rotation`, `channelMix`, `lowPass`, and host-registered DSP plugin filters).
- Single byte ranges on finite PCM/WAV representations: `200`/`206`, `Content-Range`, `Accept-Ranges`, and `416` with `Content-Range: bytes */total`. Ranges that include the WAV header return the correct header bytes, and unaligned PCM ranges seek to the preceding millisecond and skip the remaining bytes. Multi-range and malformed `Range` headers are ignored. `bytes=0-` is served as a normal `200` without `Content-Length`. When the source duration is unknown (for example a live stream), `Accept-Ranges: none` is returned and range headers are ignored.
- `HEAD` requests return the same representation headers (including `Content-Range` and `Content-Length`) without opening an audio session or streaming a body; `format=formats` returns its JSON headers without the body.
- NodeLink-style CORS headers, `OPTIONS` preflight responses, and passthrough `X-NodeLink-*` metadata headers. Base64 `encodedTrack` values whose `+` characters arrive as query-string spaces are restored before decoding. Invalid `filters` query JSON is ignored with the default `{}`, matching NodeLink; invalid POST filters are rejected.
- Continuous streaming with `http_stream_chunk` / `http_stream_end` / `http_stream_error`, and `http_cancel` cleanup that closes the host audio session.
- Buffered `handle_http` fallback with the configured body-size cap for older hosts.

### Request shape

#### GET

```http
GET /v4/loadstream?encodedTrack=<encoded-track>&format=raw&volume=100&position=0
Authorization: <node-password>
Range: bytes=0-1048575
```

```http
GET /v4/loadstream?encodedTrack=<encoded-track>&format=formats
Authorization: <node-password>
```

#### POST

```http
POST /v4/loadstream
Authorization: <node-password>
Content-Type: application/json

{
  "encodedTrack": "<encoded-track>",
  "format": "wav",
  "volume": 80,
  "position": 15000,
  "filters": { "equalizer": [{ "band": 1, "gain": 0.2 }] }
}
```

By default, requests without a `format` parameter use `raw`. Set `CANTUS_LOADSTREAM_DEFAULT_FORMAT=passthrough` to default to source passthrough instead (for example on an older Cantus host).

## What it does

- Registers the authenticated root route `GET/HEAD/POST/OPTIONS /v4/loadstream` as a streaming route.
- Resolves tracks through Cantus (`sources.open_stream` for passthrough, `audio.open` with `track` for decoded audio).
- Streams decoded PCM/WAV through the Cantus audio host without buffering the whole track.
- Applies volume, position seek, and Cantus filter chains, including registered DSP plugin filters.
- Forwards source headers and byte ranges on passthrough.
- Enforces Cantus' `allowHostFunctions` / `denyHostFunctions` and stream egress policy (`allowStreamHosts` / `denyStreamHosts`) through host calls.
- Performs its own DNS/IP checks on the passthrough fetch path (the plugin fetches passthrough URLs directly, so host-side stream egress policy does not govern that outbound fetch).
- Keeps buffered fallback support for older Cantus versions.
- Returns explicit errors for unsupported options such as `itag` selection, HLS rewriting, and hosts without `audio.*`.

## What it does not do

- No source-specific `itag` selection; a non-zero `itag` returns HTTP 501.
- No HLS playlist/segment rewriting; HLS playlists are rejected.
- No exact NodeLink server feature parity (only `/v4/loadstream`).
- Unknown-duration/live decoded streams omit `Content-Length` and do not support byte ranges.

## Build

Requires Go 1.22+; there are no third-party Go dependencies.

```sh
go test -race ./...
go vet ./...
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o cantus-loadstream .
```

Place `plugin.toml` and the compiled `cantus-loadstream` binary in `plugins/cantus-loadstream/`.

Tagged release archives contain that ready-to-install pair. Their manifest version and IPC handshake version are both set from the release tag; local builds use the version declared in the source.

## Configuration

Optional environment variables:

- `CANTUS_LOADSTREAM_MAX_BYTES`: buffered `handle_http` response-body cap from 1 to 4,177,920 bytes. Streaming responses are not capped.
- `CANTUS_LOADSTREAM_TIMEOUT_SECONDS`: source resolution, audio setup, and upstream request-header timeout from 1 to 120 seconds. Streaming bodies may run longer and stop when the source ends or the client disconnects.
- `CANTUS_LOADSTREAM_DEFAULT_FORMAT`: set to `passthrough` to default to source passthrough instead of NodeLink's normal `raw` format.
