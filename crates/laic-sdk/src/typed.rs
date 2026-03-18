//! Typed skill handler with compile-time contract verification.
//!
//! Provides [`TypedSkillHandler`] — a higher-level alternative to
//! [`SkillHandler`] that operates on
//! strongly-typed I/O instead of raw bytes. The adapter automatically
//! handles Arrow IPC serialization and deserialization, while the
//! compiler verifies that the handler's types match the contract.

use async_trait::async_trait;
use laic_core::{ArrowSerializable, Metadata, Result, SkillContract, SkillDescriptor};
use std::future::Future;
use std::marker::PhantomData;

use crate::provider::{SkillHandler, SkillRequest, SkillResponse};

/// Context information for a typed skill handler invocation.
///
/// Constructed from [`SkillRequest`] by destructuring (zero-copy for
/// `Metadata`). The `payload` field is consumed by deserialization and
/// does not appear here.
#[derive(Debug)]
pub struct RequestContext {
    /// Request ID for correlation.
    pub request_id: u64,
    /// Skill ID being invoked.
    pub skill_id: String,
    /// Timestamp of the request (nanoseconds since epoch).
    pub timestamp_ns: u64,
    /// Transport-level metadata (session_id, trace_id, etc.).
    pub metadata: Metadata,
}

/// Typed skill handler trait with compile-time contract verification.
///
/// Implement this trait to create a skill handler that operates on
/// strongly-typed input/output. The contract type parameter `C`
/// binds `Input` and `Output` at compile time, ensuring type safety.
///
/// # Example
///
/// ```ignore
/// use laic_sdk::prelude::*;
///
/// struct MyHandler;
///
/// #[async_trait]
/// impl TypedSkillHandler<EchoContract> for MyHandler {
///     async fn handle(&self, input: EchoInput, ctx: RequestContext) -> Result<EchoOutput> {
///         Ok(EchoOutput { text: input.text })
///     }
/// }
/// ```
#[async_trait]
pub trait TypedSkillHandler<C: SkillContract>: Send + Sync {
    /// Handle a typed skill request.
    async fn handle(&self, input: C::Input, ctx: RequestContext) -> Result<C::Output>;
}

/// Adapter that bridges [`TypedSkillHandler`] to the raw [`SkillHandler`] trait.
///
/// Handles Arrow IPC serialization/deserialization automatically.
pub(crate) struct TypedHandlerAdapter<C, H> {
    contract: C,
    handler: H,
}

impl<C, H> TypedHandlerAdapter<C, H> {
    pub(crate) fn new(contract: C, handler: H) -> Self {
        Self { contract, handler }
    }
}

#[async_trait]
impl<C, H> SkillHandler for TypedHandlerAdapter<C, H>
where
    C: SkillContract + 'static,
    H: TypedSkillHandler<C> + 'static,
{
    async fn handle(&self, request: SkillRequest) -> Result<SkillResponse> {
        // Destructure SkillRequest to move fields without cloning (R-8 optimization).
        let SkillRequest {
            request_id,
            skill_id,
            payload,
            timestamp_ns,
            metadata,
        } = request;

        let input = match C::Input::from_arrow_ipc(&payload) {
            Ok(v) => v,
            Err(e) => {
                return Ok(SkillResponse::error(
                    request_id,
                    format!("Input deserialization failed: {}", e),
                ));
            }
        };

        let ctx = RequestContext {
            request_id,
            skill_id,
            timestamp_ns,
            metadata,
        };

        match self.handler.handle(input, ctx).await {
            Ok(output) => {
                let bytes = output.to_arrow_ipc()?;
                Ok(SkillResponse::success(request_id, bytes))
            }
            Err(e) => Ok(SkillResponse::error(request_id, e.to_string())),
        }
    }

    fn descriptor(&self) -> SkillDescriptor {
        self.contract.descriptor()
    }
}

/// Closure-based typed handler.
///
/// Wraps an `Fn(Input, RequestContext) -> Future<Output>` closure into
/// a [`TypedSkillHandler`] implementation.
pub(crate) struct FnTypedHandler<C, F> {
    f: F,
    _phantom: PhantomData<C>,
}

impl<C, F> FnTypedHandler<C, F> {
    pub(crate) fn new(f: F) -> Self {
        Self {
            f,
            _phantom: PhantomData,
        }
    }
}

#[async_trait]
impl<C, F, Fut> TypedSkillHandler<C> for FnTypedHandler<C, F>
where
    C: SkillContract,
    F: Fn(C::Input, RequestContext) -> Fut + Send + Sync,
    Fut: Future<Output = Result<C::Output>> + Send,
{
    async fn handle(&self, input: C::Input, ctx: RequestContext) -> Result<C::Output> {
        (self.f)(input, ctx).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use laic_core::contract::ArrowSerializable;
    use laic_core::error::SerializationError;

    // --- Test types ---

    #[derive(Debug, Clone, PartialEq)]
    struct TestInput {
        text: String,
    }

    impl ArrowSerializable for TestInput {
        fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
            Ok(self.text.as_bytes().to_vec())
        }
        fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
            let text = std::str::from_utf8(bytes)
                .map_err(|e| SerializationError::InvalidFormat(e.to_string()))?;
            Ok(Self {
                text: text.to_string(),
            })
        }
    }

    #[derive(Debug, Clone, PartialEq)]
    struct TestOutput {
        text: String,
    }

    impl ArrowSerializable for TestOutput {
        fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
            Ok(self.text.as_bytes().to_vec())
        }
        fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
            let text = std::str::from_utf8(bytes)
                .map_err(|e| SerializationError::InvalidFormat(e.to_string()))?;
            Ok(Self {
                text: text.to_string(),
            })
        }
    }

    #[derive(Default)]
    struct TestContract;

    impl SkillContract for TestContract {
        type Input = TestInput;
        type Output = TestOutput;
        fn skill_id(&self) -> &str {
            "test-echo"
        }
        fn name(&self) -> &str {
            "echo"
        }
        fn version(&self) -> &str {
            "1.0.0"
        }
    }

    // --- Test handler ---

    struct EchoHandler;

    #[async_trait]
    impl TypedSkillHandler<TestContract> for EchoHandler {
        async fn handle(&self, input: TestInput, _ctx: RequestContext) -> Result<TestOutput> {
            Ok(TestOutput { text: input.text })
        }
    }

    struct FailingHandler;

    #[async_trait]
    impl TypedSkillHandler<TestContract> for FailingHandler {
        async fn handle(&self, _input: TestInput, _ctx: RequestContext) -> Result<TestOutput> {
            Err(laic_core::LaicError::Contract(
                laic_core::ContractError::SkillNotFound("deliberate error".into()),
            ))
        }
    }

    fn make_request(payload: Vec<u8>) -> SkillRequest {
        SkillRequest {
            request_id: 42,
            skill_id: "test-echo".into(),
            payload,
            timestamp_ns: 1234567890,
            metadata: Metadata::new(),
        }
    }

    #[tokio::test]
    async fn test_typed_handler_adapter_success() {
        let adapter = TypedHandlerAdapter::new(TestContract, EchoHandler);
        let payload = b"hello".to_vec();
        let request = make_request(payload);

        let response = adapter.handle(request).await.unwrap();
        assert_eq!(response.request_id, 42);
        assert_eq!(response.status, crate::provider::ResponseStatus::Success);
        assert_eq!(response.payload, b"hello");
    }

    #[tokio::test]
    async fn test_typed_handler_adapter_deser_error() {
        let adapter = TypedHandlerAdapter::new(TestContract, EchoHandler);
        // Invalid UTF-8 bytes will cause deserialization to fail
        let request = make_request(vec![0xFF, 0xFE]);

        let response = adapter.handle(request).await.unwrap();
        assert_eq!(response.request_id, 42);
        assert_eq!(response.status, crate::provider::ResponseStatus::Error);
        assert!(response.error_message.unwrap().contains("deserialization"));
    }

    #[tokio::test]
    async fn test_typed_handler_adapter_handler_error() {
        let adapter = TypedHandlerAdapter::new(TestContract, FailingHandler);
        let request = make_request(b"hello".to_vec());

        let response = adapter.handle(request).await.unwrap();
        assert_eq!(response.request_id, 42);
        assert_eq!(response.status, crate::provider::ResponseStatus::Error);
        assert!(response.error_message.is_some());
    }

    #[tokio::test]
    async fn test_typed_handler_adapter_descriptor() {
        let adapter = TypedHandlerAdapter::new(TestContract, EchoHandler);
        let desc = adapter.descriptor();
        assert_eq!(desc.id, "test-echo");
        assert_eq!(desc.name, "echo");
        assert_eq!(desc.version, "1.0.0");
    }

    #[tokio::test]
    async fn test_fn_handler_success() {
        let handler = FnTypedHandler::<TestContract, _>::new(|input: TestInput, _ctx| async move {
            Ok(TestOutput { text: input.text })
        });
        let adapter = TypedHandlerAdapter::new(TestContract, handler);
        let request = make_request(b"fn-test".to_vec());

        let response = adapter.handle(request).await.unwrap();
        assert_eq!(response.status, crate::provider::ResponseStatus::Success);
        assert_eq!(response.payload, b"fn-test");
    }
}
