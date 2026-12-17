# cantus-loadstream

A Go, plugin-only compatibility shim for Cantus that exposes the NodeLink-style `GET/POST /v4/loadstream` request shape.

## Compatibility status

**This is not a full NodeLink PCM implementation.** NodeLink normally returns raw 48 kHz, 16-bit, stereo PCM. Cantus IPC plugins can resolve a track's source URL through `sources.open_stream`, but they cannot access Cantus' internal decoder or player audio pipeline.

Compatibility was source-verified against these checkouts:

- Cantus `0.1.0`, plugin protocol `1`, commit `f7cb8893679657ec973d3b611253d5ce60962308`.
- `cantus-yt` `0.1.0`, commit `b945c12de60ff634901242f5021e98cae7a78cb6`.
- `cantus-src` `0.1.0`, commit `cb89ca12b675ad4f9b8a78cb651264f088516351`.

This is a point-in-time source compatibility target, not a guarantee for other Cantus versions.

This plugin delegates track resolution to Cantus' shared source registry. Install and enable a suitable source plugin such as [cantus-yt](https://github.com/CantusDev/cantus-yt) for YouTube or [cantus-src](https://github.com/CantusDev/cantus-src) for its supported providers. The loadstream plugin does not implement those providers itself. Cantus currently exposes only URL-backed results from `sources.open_stream` to IPC host calls; non-URL streams are reported as unsupported.

This plugin therefore supports only explicit **source passthrough**:

- `format=passthrough` (also accepts `original` and `source`)
- Direct HTTP(S) source URLs returned by Cantus
- Single byte-range forwarding when the upstream source supports it
- Buffered responses capped at about 4 MiB of source bytes

Requests for `raw`, `wav`, or `formats` return HTTP 501 instead of incorrectly labeling compressed source audio as PCM. Non-default volume, position, filters, or itag selection also return HTTP 501 because the plugin cannot apply them.

The Cantus plugin HTTP API buffers responses. This plugin advertises a 16 MiB RPC response limit; because response bytes are serialized as JSON numbers, it conservatively limits the raw body to 4 MiB minus 16 KiB. It cannot provide a continuous full-track stream. HLS playlists are rejected rather than rewritten.

## Supported request shape

### GET

```http
GET /v4/loadstream?encodedTrack=<encoded-track>&format=passthrough
Authorization: <node-password>
Range: bytes=0-1048575
```

### POST

```http
POST /v4/loadstream
Authorization: <node-password>
Content-Type: application/json

{
  "encodedTrack": "<encoded-track>",
  "format": "passthrough"
}
```

The plugin parses NodeLink's `volume`, `position` (and legacy `t`), `filters`, `format`, `itag`, and format-list flags. It validates them, but returns 501 when a requested operation cannot be honored in passthrough mode.

By default, the endpoint follows NodeLink's normal default format (`raw`) and returns 501 because PCM is unavailable. To deliberately make requests without a `format` parameter use source passthrough, set:

```sh
CANTUS_LOADSTREAM_DEFAULT_FORMAT=passthrough
```

## What it does

- Registers authenticated root route `GET/POST /v4/loadstream`.
- Uses the Cantus host function `sources.open_stream` for track resolution.
- Proxies URL-backed HTTP(S) source responses and supported byte ranges.
- Applies DNS/IP checks to prevent access to private, loopback, link-local, and reserved destinations.
- Limits source response bodies to 4 MiB minus 16 KiB so the JSON-encoded RPC response stays below Cantus' 16 MiB response ceiling.
- Returns explicit errors for unsupported PCM, filters, seeking, HLS, and source formats.

## What it does not do

- No PCM decoding or encoding.
- No WAV conversion.
- No audio filters or volume processing.
- No accurate seek support.
- No HLS playlist/segment proxying; HLS playlists are rejected.
- No continuous or unbounded HTTP streaming.
- No exact NodeLink compatibility.

A real PCM-compatible endpoint needs a Cantus core streaming response/audio-pipeline API, or another supported streaming transport. These capabilities are not exposed to an IPC plugin today.

## Build

Requires Go 1.22+; there are no third-party Go dependencies.

```sh
go test ./...
go vet ./...
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o cantus-loadstream .
```

Place `plugin.toml` and the compiled `cantus-loadstream` binary in `plugins/cantus-loadstream/`.
Tagged release archives contain that ready-to-install pair. Their manifest version and IPC handshake version are both set from the release tag; local builds use the version declared in the source.

## Configuration

Optional environment variables:

- `CANTUS_LOADSTREAM_MAX_BYTES`: source body cap from 1 to 4,177,920 bytes.
- `CANTUS_LOADSTREAM_TIMEOUT_SECONDS`: request timeout from 1 to 120 seconds.
- `CANTUS_LOADSTREAM_DEFAULT_FORMAT`: set to `passthrough` to default to source passthrough instead of NodeLink's normal `raw` format.

The route uses Cantus' normal authorization middleware. Because this plugin fetches source URLs itself, Cantus' host-side `allowStreamHosts`/`denyStreamHosts` policy does not govern those outbound requests. The plugin performs its own public-IP checks; use network egress controls as an additional boundary.
