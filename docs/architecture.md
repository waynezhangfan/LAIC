# LAIC Architecture

## Overview

LAIC is structured as a layered stack. Each layer has a single responsibility and a clean boundary with the layers above and below it.

```
┌─────────────────────────────────────────────────────────┐
│                    Application Layer                     │
│         (LLM runtime, agent host, user code)            │
└───────────────────────┬─────────────────────────────────┘
                        │
┌───────────────────────▼─────────────────────────────────┐
│                     laic-sdk                             │
│   SkillProvider / SkillConsumer / SkillContract          │
│   Handles: routing, serialization, pattern dispatch      │
└──────────────┬────────────────────────┬─────────────────┘
               │                        │
┌──────────────▼──────────┐  ┌──────────▼──────────────┐
│     laic-transport      │  │      laic-gateway        │
│  Zero-copy IPC layer    │  │  Remote gateway layer    │
│  (iceoryx2 shared mem)  │  │  (QUIC + TLS/mTLS)       │
└──────────────┬──────────┘  └──────────┬───────────────┘
               │                        │
┌──────────────▼────────────────────────▼───────────────┐
│                      laic-core                         │
│   Types, errors, protocol constants, Cap'n Proto       │
└────────────────────────────────────────────────────────┘
```

## Crate Responsibilities

### laic-core

The foundation crate. Contains no runtime logic — only definitions.

- `MessageHeader` — 40-byte fixed-layout header for all IPC messages
- `MessageType` — enum of message kinds (SkillInvocation, StreamChunk, BlobRef, etc.)
- `Metadata` — compact binary key-value store for per-message metadata
- `SkillDescriptor` / `SkillContract` — skill identity and contract traits
- `LaicError` — unified error type hierarchy
- Cap'n Proto schemas for remote protocol serialization

### laic-transport

The local IPC layer. Built directly on [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2).

Key types:
- `LaicNode` — entry point for all IPC operations; wraps an iceoryx2 node
- `LaicPublisher<T>` — zero-copy publisher; loans shared memory slots
- `LaicSubscriber<T>` — zero-copy subscriber; receives without copying
- `LaicNotifier` / `LaicListener` — event notification (non-data signals)
- `AsyncSubscriber` / `AsyncListener` — Tokio-compatible async wrappers
- `BlobPool` — shared memory pool for large payloads (>64KB)

All types transmitted via IPC must be `#[repr(C)]`, `Copy`, and fixed-size. No heap allocation crosses the shared memory boundary.

### laic-sdk

The high-level API that application code interacts with. Abstracts over transport selection.

- `SkillProvider` — hosts a skill; receives requests, dispatches to handlers, sends responses
- `SkillConsumer` — invokes a skill; sends requests, receives responses
- `LaicConfig` — runtime configuration (node name, timeouts, blob support)
- Communication patterns: `call()`, `stream()`, `bidi_stream()`, blob transfer

The SDK uses `laic-transport` for local communication and `laic-gateway` client for remote communication. The application code does not need to know which transport is active.

### laic-gateway

The remote gateway. Bridges QUIC connections to local IPC skill providers.

Components:
- `GatewayServer` — accepts QUIC connections, authenticates clients, routes requests
- `IpcBridge` — translates between remote protobuf messages and local IPC messages
- `ServiceDiscovery` — discovers active local skill providers via iceoryx2 service enumeration
- `BlobStore` — server-side blob staging for large payload transfers
- `Auth` — pluggable authentication (token-based or mTLS)

The gateway is a standalone binary (`laic-gateway`). It does not need to be embedded in the application.

### laic-test-utils

Shared test infrastructure:
- `spawn_provider` / `spawn_consumer` — cross-process test helpers
- `wait_for_service` — poll until an IPC service becomes available
- `cleanup_shm` — remove shared memory segments after tests

### laicc

The LAIC compiler. Generates Rust code from skill contract definitions.

- Parses `.laic` skill contract files
- Generates typed request/response structs and `SkillContract` implementations
- Currently in early development

## Transport Layer: Local IPC

Local IPC uses iceoryx2's publish-subscribe model over shared memory.

Each skill creates a set of named IPC services:

```
laic/skill/{provider-name}-requests       ← consumer publishes here
laic/skill/{provider-name}-responses      ← provider publishes here
laic/skill/{provider-name}-stream         ← provider streams chunks here
laic/skill/{provider-name}-stream-reverse ← consumer streams chunks here (bidi)
laic/skill/{provider-name}-caps           ← provider announces capabilities
laic/skill/{provider-name}-consumer-caps  ← consumer announces capabilities
laic/skill/{provider-name}-blob-requests  ← blob transfer requests
```

The zero-copy path works as follows:

1. Consumer calls `publisher.loan()` — gets a mutable reference to a shared memory slot
2. Consumer writes the request directly into shared memory
3. Consumer calls `sample.send()` — makes the slot visible to subscribers
4. Provider receives the slot reference — reads without copying
5. Provider loans a response slot, writes, sends

No data is copied between processes. The only overhead is the slot metadata update.

## Transport Layer: Remote Gateway

Remote communication uses QUIC (via Quinn) with TLS.

Connection flow:
1. Client connects to gateway over QUIC
2. Client sends a `Handshake` request with protocol version and auth token
3. Gateway validates and responds with server fingerprint
4. Client sends skill invocation requests as protobuf-encoded `Request` messages
5. Gateway translates to IPC, forwards to local provider, translates response back

The gateway supports:
- Token authentication (bearer token in request metadata)
- Mutual TLS (client certificate verification)
- Optional Prometheus metrics endpoint

## Message Flow: Local Call

```
Consumer                    Shared Memory                  Provider
   │                             │                             │
   │── loan() ──────────────────►│                             │
   │◄─ SampleMut ───────────────│                             │
   │                             │                             │
   │── write request ───────────►│                             │
   │── send() ──────────────────►│                             │
   │                             │◄── receive() ──────────────│
   │                             │                             │── dispatch to handler
   │                             │                             │
   │                             │◄── loan() ─────────────────│
   │                             │◄── write response ─────────│
   │                             │◄── send() ─────────────────│
   │◄── receive() ──────────────│                             │
```

## Message Flow: Remote Call

```
Remote Client          Gateway              Local Provider
     │                    │                      │
     │── QUIC connect ───►│                      │
     │── Handshake ───────►│                      │
     │◄─ HandshakeResp ───│                      │
     │                    │                      │
     │── Request ─────────►│                      │
     │                    │── IPC request ───────►│
     │                    │◄─ IPC response ───────│
     │◄─ Response ────────│                      │
```

## Capability Negotiation

Before the first request, provider and consumer exchange `Capabilities` structs over dedicated IPC channels. Capabilities include:

- `supports_blob` — whether large payload transfer is supported
- `max_inline_payload` — maximum inline payload size
- `credit_window` — flow control credit (for streaming)

Negotiation takes the minimum of both sides' capabilities, ensuring backward compatibility.

## Design Constraints

- All IPC message types must be `#[repr(C)]` and `Copy` — no heap allocation in the hot path
- Service names follow the `laic/skill/{name}-{suffix}` convention — enforced by `ServiceName`
- The gateway is stateless with respect to skill logic — it only routes and translates
- Authentication is enforced at the gateway boundary; local IPC has no auth layer
