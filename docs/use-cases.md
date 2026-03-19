# LAIC Use Cases

LAIC provides a communication substrate for AI systems. This document describes the primary use cases and how LAIC addresses them.

---

## 1. LLM ↔ LLM Communication

**Scenario**: Two language model instances running on the same machine need to exchange messages — for example, a draft model and a verifier model in a speculative decoding pipeline.

**Without LAIC**: The models communicate via HTTP, a message queue, or shared files. Each message involves serialization, network stack overhead, and at least one memory copy.

**With LAIC**: Both models register as skill providers and consumers. Messages pass through shared memory with zero copies. Latency is in the microsecond range.

```rust
// Model A — provider side
let provider = SkillProvider::new("model-a", config)?;
provider.register(EchoSkill)?;
provider.serve().await?;

// Model B — consumer side
let consumer = SkillConsumer::new("model-b", config)?;
consumer.connect("model-a").await?;
let response = consumer.call("echo", payload).await?;
```

---

## 2. Agent ↔ Agent Coordination

**Scenario**: A multi-agent system where specialized agents (search, code execution, summarization) need to invoke each other's capabilities.

**Without LAIC**: Each agent exposes an HTTP endpoint. The orchestrator manages routing, retries, and serialization. Adding a new agent requires updating routing configuration.

**With LAIC**: Each agent registers its skills by name. Any agent can discover and invoke any other agent's skills without central routing configuration. Service discovery is automatic via iceoryx2 service enumeration.

```rust
// Search agent registers its skill
provider.register(SearchSkill)?;

// Code agent invokes search directly
let results = consumer.call("search", query_payload).await?;
```

For cross-machine agent coordination, the gateway bridges local IPC to remote QUIC connections transparently.

---

## 3. LLM ↔ Agent Invocation

**Scenario**: A language model needs to invoke tools or agents as part of its inference loop — for example, calling a code execution agent to run generated code and return results.

**Without LAIC**: The model runtime calls an HTTP endpoint. Round-trip latency adds up across many tool calls in a single inference pass.

**With LAIC**: The model runtime uses `SkillConsumer` to invoke agents over shared memory. For token streaming use cases, the agent can stream results back chunk by chunk.

```rust
// LLM runtime invokes a code execution agent
let mut stream = consumer.stream("code-exec", code_payload).await?;
while let Some(chunk) = stream.next().await {
    // process output tokens as they arrive
}
```

---

## 4. Token Streaming

**Scenario**: An LLM generates tokens and needs to stream them to a consumer (UI, another model, or a logging system) as they are produced.

LAIC's streaming pattern supports this natively:

- Provider sends `StreamChunk` messages as tokens are generated
- Consumer receives chunks in order with backpressure support
- `StreamEnd` signals completion
- `StreamCancel` allows early termination

```rust
// Provider — stream tokens
for token in generated_tokens {
    provider.send_chunk(request_id, token.as_bytes()).await?;
}
provider.end_stream(request_id).await?;

// Consumer — receive tokens
let mut stream = consumer.stream("llm", prompt_payload).await?;
while let Some(chunk) = stream.next().await? {
    print!("{}", String::from_utf8_lossy(&chunk));
}
```

---

## 5. Large Payload Transfer (Embeddings, Tensors)

**Scenario**: A model needs to pass a large embedding vector or tensor (hundreds of MB) to another process — for example, passing activations between pipeline stages.

**Without LAIC**: The data is serialized to bytes, copied into a message buffer, sent over a socket, and deserialized on the other side. For large tensors this is prohibitively slow.

**With LAIC**: The sender writes the tensor directly into a shared memory blob slot. The receiver reads from the same physical memory. No copying occurs.

```rust
// Sender — write tensor into shared memory
let blob_ref = blob_pool.allocate(tensor_size)?;
blob_pool.write(blob_ref, tensor_bytes)?;
consumer.call_blob("embedding-store", blob_ref).await?;

// Receiver — read tensor from shared memory
let blob_ref = request.blob_ref();
let tensor_bytes = blob_pool.read(blob_ref)?;
```

---

## 6. Cross-Machine AI Pipelines

**Scenario**: Parts of an AI pipeline run on different machines — for example, a GPU server running inference and a CPU server handling pre/post-processing.

**With LAIC**: The gateway bridges the two machines. The application code on each side uses the same `SkillProvider` / `SkillConsumer` API. The transport difference (local IPC vs. remote QUIC) is transparent.

```
Machine A (GPU)                    Machine B (CPU)
┌─────────────────┐                ┌─────────────────┐
│  LLM Provider   │                │  Pre-processor  │
│  (laic-sdk)     │                │  (laic-sdk)     │
│       │         │                │       │         │
│  laic-transport │                │  laic-transport │
│       │         │                │       │         │
│  laic-gateway ◄─┼── QUIC/TLS ───►─ laic-gateway   │
└─────────────────┘                └─────────────────┘
```

---

## 7. Python AI Ecosystem Integration (Planned)

**Scenario**: A Python-based AI application (LangChain, AutoGen, custom agent) needs to communicate with a Rust-based skill provider at low latency.

A future Python binding built with PyO3 will expose the same IPC primitives. The planned API shape:

```python
# Planned — not yet implemented
import laic_ipc

client = laic_ipc.IpcClient("my-agent")
client.connect("echo")

# Synchronous call
result = client.call("echo", b"hello world", provider_name="echo")

# Streaming
for chunk in client.stream("llm", prompt_bytes, provider_name="llm"):
    print(chunk.decode())
```

The binding will target zero-copy where possible: large responses read directly from shared memory via `memoryview` without copying into Python heap.

> **Status**: The Python SDK is deferred from this release. Only the protocol definition file (`sdk/python/proto/laic_protocol.proto`) is included in the current snapshot. Implementation will follow in a subsequent release.

---

## Out of Scope

LAIC is intentionally scoped to the communication layer. The following are explicitly out of scope:

- **Orchestration** — LAIC does not schedule or coordinate agent workflows
- **Planning / reasoning** — LAIC does not make decisions about which agents to invoke
- **Model serving** — LAIC does not load or run models
- **Marketplace / registry** — LAIC does not provide a central service catalog
- **Authentication for local IPC** — local shared memory has no auth layer; trust is established at the OS process boundary
