# LAIC Protocol

This document describes the LAIC wire protocol for both the local IPC layer and the remote gateway layer.

## Protocol Versions

| Version | Status | Notes |
|---------|--------|-------|
| v1 | Deprecated | 32-byte header, no metadata support |
| v2 | Current | 40-byte header, metadata prefix, priority flags |

All current implementations use protocol version 2. The version field in the message header allows future backward-compatible extensions.

---

## Local IPC Protocol

### Message Header (40 bytes)

Every IPC message begins with a fixed 40-byte header:

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
├───────────────────────────────────────────────────────────────┤
│                    magic (4 bytes: 0x4C414943 "LAIC")         │
├───────────────────────────────────────────────────────────────┤
│         version (2 bytes: 0x0002)     │  message_type (2 B)  │
├───────────────────────────────────────────────────────────────┤
│                    payload_size (4 bytes)                     │
├───────────────────────────────────────────────────────────────┤
│                    request_id (8 bytes)                       │
│                                                               │
├───────────────────────────────────────────────────────────────┤
│                    timestamp_ns (8 bytes)                     │
│                                                               │
├───────────────────────────────────────────────────────────────┤
│  metadata_size (2 bytes) │ flags (1 B) │  _reserved (5 bytes)│
└───────────────────────────────────────────────────────────────┘
```

| Field | Size | Description |
|-------|------|-------------|
| `magic` | 4 bytes | `0x4C414943` ("LAIC" in ASCII). Validates message origin. |
| `version` | 2 bytes | Protocol version. Currently `2`. |
| `message_type` | 2 bytes | Message kind (see table below). |
| `payload_size` | 4 bytes | Size of user payload in bytes, excluding metadata prefix. |
| `request_id` | 8 bytes | Monotonically increasing request identifier. Used to match responses to requests. |
| `timestamp_ns` | 8 bytes | Unix timestamp in nanoseconds at message creation. |
| `metadata_size` | 2 bytes | Size of metadata prefix in the payload buffer. `0` means no metadata. |
| `flags` | 1 byte | Priority bits (bits 0-1) and reserved bits. |
| `_reserved` | 5 bytes | Must be zeroed. Reserved for future extensions. |

### Message Types

| Value | Name | Direction | Description |
|-------|------|-----------|-------------|
| 1 | `SkillInvocation` | Consumer → Provider | Inline skill request |
| 2 | `SkillResponse` | Provider → Consumer | Inline skill response |
| 3 | `Heartbeat` | Either | Keep-alive signal |
| 4 | `Discovery` | Either | Service discovery |
| 5 | `SkillInvocationBlob` | Consumer → Provider | Skill request with blob reference |
| 6 | `SkillResponseBlob` | Provider → Consumer | Skill response with blob reference |
| 7 | `StreamChunk` | Provider → Consumer | Streaming response chunk |
| 8 | `StreamEnd` | Provider → Consumer | End of streaming response |
| 9 | `StreamAck` | Consumer → Provider | Backpressure acknowledgment |
| 10 | `StreamChunkReverse` | Consumer → Provider | Bidirectional stream chunk |
| 11 | `StreamEndReverse` | Consumer → Provider | End of reverse stream |
| 12 | `StreamCancel` | Either | Cancel an active stream |
| 13 | `Broadcast` | Provider → N consumers | Topic broadcast (fire-and-forget) |
| 14 | `CreditUpdate` | Either | Flow control credit update (reserved) |

### IPC Request Structure

```
┌──────────────────────────────────────────────────────┐
│  MessageHeader (40 bytes)                            │
├──────────────────────────────────────────────────────┤
│  skill_id: [u8; 64]   (fixed buffer)                 │
├──────────────────────────────────────────────────────┤
│  skill_id_len: u8     (actual length)                │
├──────────────────────────────────────────────────────┤
│  _padding: [u8; 7]    (alignment)                    │
├──────────────────────────────────────────────────────┤
│  payload: [u8; N]     (default N = 65536 = 64KB)     │
│                                                      │
│  ┌────────────────────────────────────────────────┐  │
│  │ [metadata prefix: metadata_size bytes]         │  │
│  ├────────────────────────────────────────────────┤  │
│  │ [user payload: payload_size bytes]             │  │
│  └────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────┘
```

### IPC Response Structure

```
┌──────────────────────────────────────────────────────┐
│  MessageHeader (40 bytes)                            │
├──────────────────────────────────────────────────────┤
│  status: u8           (0=success, 1=error, 2=timeout)│
├──────────────────────────────────────────────────────┤
│  error_len: u8        (length of error message)      │
├──────────────────────────────────────────────────────┤
│  _padding: [u8; 6]    (alignment)                    │
├──────────────────────────────────────────────────────┤
│  error_msg: [u8; 256] (error message buffer)         │
├──────────────────────────────────────────────────────┤
│  payload: [u8; N]     (default N = 65536 = 64KB)     │
└──────────────────────────────────────────────────────┘
```

### Metadata Format

When `metadata_size > 0`, the payload buffer begins with a compact binary metadata block:

```
entry_count: u16 (little-endian)
Entry[] {
    key_len:   u8
    key:       [u8; key_len]    (UTF-8)
    value_len: u16 (little-endian)
    value:     [u8; value_len]  (arbitrary bytes)
}
```

Constraints:
- Key length: max 255 bytes
- Value length: max 65535 bytes
- Empty metadata (`metadata_size = 0`) has zero overhead

### Payload Size Classes

| Type alias | Size | Use case |
|------------|------|----------|
| `SmallPayload` | 1 KB | Control messages, short text |
| `MediumPayload` | 64 KB | Default for skill requests/responses |
| `LargePayload` | 1 MB | Large inline payloads |

For payloads exceeding the inline limit, use the blob transfer mechanism.

### Blob Transfer Protocol

Large payloads (>64KB) are transferred via the shared memory blob pool.

1. **Allocate**: Provider or consumer allocates a slot in the `BlobPool`
2. **Write**: Data is written directly into the shared memory slot
3. **Reference**: A `BlobRef` (28 bytes) is sent in a `SkillInvocationBlob` or `SkillResponseBlob` message
4. **Read**: Receiver reads from the slot using the `BlobRef`
5. **Release**: Receiver releases the slot when done

`BlobRef` structure (28 bytes):

| Field | Size | Description |
|-------|------|-------------|
| `pool_id` | 4 bytes | Pool identifier (for future multi-pool support) |
| `slot_index` | 4 bytes | Slot index within the pool |
| `generation` | 4 bytes | Generation counter (ABA protection) |
| `size` | 4 bytes | Actual data size in bytes |
| `checksum` | 4 bytes | CRC32 checksum (0 = no checksum) |
| `flags` | 1 byte | Compression/encryption flags |
| `_reserved` | 7 bytes | Must be zeroed |

### Service Naming Convention

IPC services follow a strict naming convention enforced by `ServiceName`:

```
laic/skill/{provider-name}-requests
laic/skill/{provider-name}-responses
laic/skill/{provider-name}-stream
laic/skill/{provider-name}-stream-reverse
laic/skill/{provider-name}-caps
laic/skill/{provider-name}-consumer-caps
laic/skill/{provider-name}-blob-requests
laic/skill/{provider-name}-stream-ack
```

Provider names must be non-empty, contain only alphanumeric characters and hyphens, and not exceed 64 bytes.

### Capability Negotiation

Before the first request, provider and consumer exchange `Capabilities` structs:

```
Capabilities (fixed-size, #[repr(C)]) {
    magic:             u32   // 0x4C414943
    version:           u16   // protocol version
    flags:             u16   // capability flags
    max_inline_payload: u32  // max inline payload size
    credit_window:     u32   // flow control credit
    _reserved:         [u8; 8]
}
```

Capability flags:

| Bit | Name | Description |
|-----|------|-------------|
| 0 | `SUPPORTS_BLOB` | Large payload transfer supported |
| 1 | `SUPPORTS_STREAMING` | Streaming responses supported |
| 2 | `SUPPORTS_BIDI` | Bidirectional streaming supported |
| 3 | `SUPPORTS_CREDIT_FLOW` | Credit-based flow control supported |

Negotiated capability = bitwise AND of provider and consumer flags.

---

## Remote Gateway Protocol

The remote gateway uses Protocol Buffers over QUIC streams.

### Proto Schema Location

```
crates/laic-gateway/proto/laic_protocol.proto
```

The same proto file is mirrored to:
- `sdk/python/proto/laic_protocol.proto`
- `sdk/typescript/proto/laic_protocol.proto`

A CI test (`proto_sync`) verifies all three copies are identical.

### Message Envelope

All remote messages are wrapped in a `Request` or `Response` envelope:

```protobuf
message Request {
    RequestId id = 1;
    Timestamp timestamp = 2;
    oneof payload {
        HandshakeRequest handshake = 10;
        CallRequest call = 11;
        StreamRequest stream = 12;
        BlobUploadRequest blob_upload = 13;
        BlobDownloadRequest blob_download = 14;
        ControlRequest control = 15;
    }
}

message Response {
    RequestId id = 1;
    Timestamp timestamp = 2;
    oneof payload {
        HandshakeResponse handshake = 10;
        CallResponse call = 11;
        StreamChunk stream_chunk = 12;
        BlobUploadResponse blob_upload = 13;
        BlobDownloadResponse blob_download = 14;
        ControlResponse control = 15;
    }
}
```

### Handshake

The first message on every connection must be a `HandshakeRequest`:

```protobuf
message HandshakeRequest {
    uint32 protocol_version = 1;
    string client_id = 2;
    string auth_token = 3;
    map<string, string> metadata = 4;
}
```

The gateway responds with a `HandshakeResponse` containing the server fingerprint. Subsequent requests on the same connection do not need to re-authenticate.

### Error Codes

| Code | Name | Description |
|------|------|-------------|
| 0 | `OK` | Success |
| 1 | `NOT_FOUND` | Skill not found |
| 2 | `UNAVAILABLE` | Provider not available |
| 3 | `INVALID_REQUEST` | Malformed request |
| 4 | `INTERNAL` | Internal gateway error |
| 5 | `TIMEOUT` | Request timed out |
| 6 | `UNAUTHENTICATED` | Authentication required |
| 7 | `PERMISSION_DENIED` | Insufficient permissions |

### Transport Security

The gateway supports three TLS modes:

| Mode | Description |
|------|-------------|
| Self-signed | Gateway generates a self-signed certificate at startup |
| CA-issued | Gateway uses a certificate issued by a provided CA |
| mTLS | Both server and client present certificates; client cert verified against CA |

mTLS is configured via `gateway.example.toml`:

```toml
[tls]
cert_path = "server.pem"
key_path = "server.key"

[tls.mtls]
client_ca_path = "client-ca.pem"
require_client_cert = true
```
