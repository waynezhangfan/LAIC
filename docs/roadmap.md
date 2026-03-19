# LAIC Roadmap

This document describes the current implementation status and planned future work.

## Current Release (v0.1.0)

### Implemented

**Core protocol**
- Protocol v2 message format (40-byte header, metadata prefix, priority flags)
- All 14 message types (request/response, streaming, blob, broadcast, control)
- Capability negotiation between provider and consumer
- Metadata key-value store with compact binary encoding

**Local IPC transport** (`laic-transport`)
- Zero-copy publish/subscribe over iceoryx2 shared memory
- `LaicPublisher` / `LaicSubscriber` — loan-based zero-copy API
- `LaicNotifier` / `LaicListener` — event notification
- `AsyncSubscriber` / `AsyncListener` — Tokio integration
- `BlobPool` — shared memory pool for large payloads (>64KB)

**Skill SDK** (`laic-sdk`)
- `SkillProvider` — host a skill, receive requests, send responses
- `SkillConsumer` — invoke a skill, receive responses
- Four communication patterns: call, stream, bidi_stream, blob
- `LaicConfig` — runtime configuration

**Remote gateway** (`laic-gateway`)
- QUIC transport via Quinn
- TLS with self-signed, CA-issued, and mTLS modes
- Token-based authentication
- Service discovery via iceoryx2 service enumeration
- Blob staging for large payload transfers
- Optional Prometheus metrics endpoint

**Tooling**
- `laic-inspect` — CLI tool for inspecting active IPC services
- `laicc` — skill contract compiler (early stage, AST + codegen skeleton)

**Examples**
- `hello-skill` — echo skill with request/response, streaming, bidi, and blob patterns

---

## Planned

### Near-term

**Python SDK** (planned)
- PyO3 binding for local IPC (`laic_ipc` Python module)
- `IpcClient` — call, stream, bidi_stream from Python
- `IpcProvider` — host a skill from Python
- Zero-copy response reading via `memoryview`
- Gateway client SDK for cross-machine Python access
- Only the protocol definition file (`sdk/python/proto/laic_protocol.proto`) is included in this release

**TypeScript SDK** (planned)
- Gateway client for browser and Node.js environments
- Protobuf-based request/response over QUIC (Node.js) or WebTransport (browser)
- Only the protocol definition file (`sdk/typescript/proto/laic_protocol.proto`) is included in this release

**laicc compiler**
- Full `.laic` skill contract file parsing
- Code generation for Rust, Python, TypeScript
- Schema versioning and compatibility checking

### Medium-term

**Performance**
- Credit-based flow control for streaming (currently reserved, not active)
- Dynamic credit adjustment (`CreditUpdate` message type)
- Compression support for blob transfers (LZ4, flagged in `BlobRef`)

**Observability**
- Structured tracing integration (OpenTelemetry)
- Per-skill latency and throughput metrics
- Shared memory utilization reporting

**Security**
- Encryption support for blob transfers (flagged in `BlobRef`, not yet implemented)
- Fine-grained capability-based access control for local IPC

### Long-term

**Multi-machine topology**
- Gateway federation (gateway-to-gateway routing)
- Service mesh integration

**Additional language bindings**
- Go SDK
- Java/Kotlin SDK

---

## What LAIC Will Not Do

The following are permanently out of scope:

- Agent orchestration or workflow scheduling
- Model loading or inference
- Central service registry or marketplace
- Planning or reasoning layers
- Platform business logic

LAIC is a communication substrate. Scope decisions are intentional and will not drift.

---

## Versioning

LAIC follows [Semantic Versioning](https://semver.org/).

During the `0.x` series:
- `0.x.0` — breaking changes to public API or wire protocol
- `0.x.y` — backward-compatible additions and bug fixes

The wire protocol version (`PROTOCOL_VERSION` in `laic-core`) is independent of the crate version. Protocol v2 is stable and will not change in a breaking way without a major version bump.
