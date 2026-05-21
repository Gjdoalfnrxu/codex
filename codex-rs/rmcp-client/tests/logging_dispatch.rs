//! Integration test: verify that `on_logging_message` (the rmcp trait method)
//! routes through to the `send_logging_message` callback.
//!
//! This test spins up an in-process MCP server-client pair using
//! `tokio::io::duplex()`.  The stub server emits a `notifications/message`
//! via the server's `RunningService::peer()` after initialization.
//! The client registers a `send_logging_message` callback that records
//! captured payloads.  The test asserts the callback received the notification
//! that was sent over the wire, proving the full dispatch chain:
//!
//! ```text
//! wire → rmcp dispatch → Service::handle_notification
//!     → ClientHandler::on_logging_message
//!     → LoggingClientHandler::invoke_logging_callback
//!     → send_logging_message callback (our assertion point)
//! ```

use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use codex_rmcp_client::ElicitationAction;
use codex_rmcp_client::ElicitationResponse;
use codex_rmcp_client::InProcessTransportFactory;
use codex_rmcp_client::RmcpClient;
use codex_rmcp_client::SendLoggingMessage;
use futures::FutureExt;
use futures::future::BoxFuture;
use rmcp::ErrorData as McpError;
use rmcp::ServiceExt;
use rmcp::handler::server::ServerHandler;
use rmcp::model::ClientCapabilities;
use rmcp::model::ElicitationCapability;
use rmcp::model::Implementation;
use rmcp::model::InitializeRequestParams;
use rmcp::model::ListToolsResult;
use rmcp::model::LoggingLevel;
use rmcp::model::LoggingMessageNotification;
use rmcp::model::LoggingMessageNotificationParam;
use rmcp::model::PaginatedRequestParams;
use rmcp::model::ProtocolVersion;
use rmcp::model::ServerCapabilities;
use rmcp::model::ServerInfo;
use rmcp::model::ServerNotification;
use serde_json::json;
use tokio::io::DuplexStream;
use tokio::sync::Mutex as AsyncMutex;

// ---------------------------------------------------------------------------
// Stub server — no-op, just enables logging capability
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct MinimalServer;

impl ServerHandler for MinimalServer {
    fn get_info(&self) -> ServerInfo {
        ServerInfo {
            capabilities: ServerCapabilities::builder()
                .enable_logging()
                .build(),
            ..ServerInfo::default()
        }
    }

    fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: rmcp::service::RequestContext<rmcp::service::RoleServer>,
    ) -> impl std::future::Future<Output = Result<ListToolsResult, McpError>> + Send + '_ {
        async move {
            Ok(ListToolsResult {
                tools: vec![],
                next_cursor: None,
                meta: None,
            })
        }
    }
}

// ---------------------------------------------------------------------------
// Single-use in-process transport factory
// ---------------------------------------------------------------------------

struct InProcessStreamFactory {
    stream: Arc<AsyncMutex<Option<DuplexStream>>>,
}

impl InProcessStreamFactory {
    fn new(stream: DuplexStream) -> Self {
        Self {
            stream: Arc::new(AsyncMutex::new(Some(stream))),
        }
    }
}

impl InProcessTransportFactory for InProcessStreamFactory {
    fn open(&self) -> BoxFuture<'static, io::Result<DuplexStream>> {
        let stream = Arc::clone(&self.stream);
        async move {
            stream
                .lock()
                .await
                .take()
                .ok_or_else(|| io::Error::other("InProcessStreamFactory: stream already consumed"))
        }
        .boxed()
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn init_params() -> InitializeRequestParams {
    InitializeRequestParams {
        meta: None,
        capabilities: ClientCapabilities {
            experimental: None,
            extensions: None,
            roots: None,
            sampling: None,
            elicitation: Some(ElicitationCapability {
                form: None,
                url: None,
            }),
            tasks: None,
        },
        client_info: Implementation {
            name: "codex-test-logging".into(),
            version: "0.0.0-test".into(),
            title: Some("Logging dispatch test".into()),
            description: None,
            icons: None,
            website_url: None,
        },
        protocol_version: ProtocolVersion::V_2025_06_18,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Full dispatch path: wire → rmcp → on_logging_message → callback.
///
/// This is the regression guard for B-4: if `on_logging_message` stops
/// calling `invoke_logging_callback`, this test fails even though all unit
/// tests in `logging_client_handler` still pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn on_logging_message_dispatches_to_callback() -> anyhow::Result<()> {
    let expected_data = json!({"status": "initialized", "code": 42});
    let captured: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));

    // In-process transport via duplex streams.
    let (client_stream, server_stream) = tokio::io::duplex(64 * 1024);

    // The MCP handshake requires both sides to be running concurrently.
    // Spawn the server initialization in the background; the client drives
    // the handshake from this task.
    let (server_tx, server_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let running = MinimalServer
            .serve(server_stream)
            .await
            .expect("server serve must not fail");
        // Send the RunningService handle back so this task can use the peer.
        let _ = server_tx.send(running);
        // Keep the task alive long enough for the client to receive notifications.
        tokio::time::sleep(Duration::from_secs(2)).await;
    });

    // Build the client using the single-use in-process factory.
    let client = RmcpClient::new_in_process_client(Arc::new(InProcessStreamFactory::new(
        client_stream,
    )))
    .await?;

    let captured_for_cb = Arc::clone(&captured);
    let callback: SendLoggingMessage = Box::new(move |params: LoggingMessageNotificationParam| {
        let cap = Arc::clone(&captured_for_cb);
        async move {
            cap.lock().unwrap().push(params.data);
            Ok(())
        }
        .boxed()
    });

    client
        .initialize(
            init_params(),
            Some(Duration::from_secs(5)),
            Box::new(|_, _| {
                async {
                    Ok(ElicitationResponse {
                        action: ElicitationAction::Accept,
                        content: Some(json!({})),
                        meta: None,
                    })
                }
                .boxed()
            }),
            Some(callback),
        )
        .await?;

    // Both sides are now initialized.  Get the server handle and send a
    // logging notification from the server side via RunningService::peer().
    let running_server = server_rx
        .await
        .expect("server RunningService must be delivered");

    let notification_data = expected_data.clone();
    running_server
        .peer()
        .send_notification(ServerNotification::LoggingMessageNotification(
            LoggingMessageNotification::new(LoggingMessageNotificationParam {
                level: LoggingLevel::Info,
                logger: Some("test-stub".to_string()),
                data: notification_data,
            }),
        ))
        .await?;

    // Give rmcp's background dispatch task a moment to process the notification.
    // rmcp spawns each notification in its own tokio::spawn, so we wait briefly.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let recorded = captured.lock().unwrap().clone();
    assert_eq!(
        recorded.len(),
        1,
        "expected exactly 1 notification via callback, got {}: {recorded:?}",
        recorded.len()
    );
    assert_eq!(
        recorded[0], expected_data,
        "callback data must match what the server sent"
    );

    Ok(())
}
