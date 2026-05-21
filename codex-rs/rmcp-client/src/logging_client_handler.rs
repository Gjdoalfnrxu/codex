use std::sync::Arc;

use rmcp::ClientHandler;
use rmcp::RoleClient;
use rmcp::model::CancelledNotificationParam;
use rmcp::model::ClientInfo;
use rmcp::model::CreateElicitationRequestParams;
use rmcp::model::CreateElicitationResult;
use rmcp::model::LoggingLevel;
use rmcp::model::LoggingMessageNotificationParam;
use rmcp::model::ProgressNotificationParam;
use rmcp::model::ResourceUpdatedNotificationParam;
use rmcp::service::NotificationContext;
use rmcp::service::RequestContext;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::rmcp_client::SendElicitation;
use crate::rmcp_client::SendLoggingMessage;

#[derive(Clone)]
pub(crate) struct LoggingClientHandler {
    client_info: ClientInfo,
    send_elicitation: Arc<SendElicitation>,
    /// Optional callback for surfacing `notifications/message` into the session.
    /// `None` means the server has `surface_notifications: false` (the default).
    send_logging_message: Option<Arc<SendLoggingMessage>>,
}

impl LoggingClientHandler {
    pub(crate) fn new(
        client_info: ClientInfo,
        send_elicitation: SendElicitation,
        send_logging_message: Option<SendLoggingMessage>,
    ) -> Self {
        Self {
            client_info,
            send_elicitation: Arc::new(send_elicitation),
            send_logging_message: send_logging_message.map(Arc::new),
        }
    }
}

impl ClientHandler for LoggingClientHandler {
    async fn create_elicitation(
        &self,
        request: CreateElicitationRequestParams,
        context: RequestContext<RoleClient>,
    ) -> Result<CreateElicitationResult, rmcp::ErrorData> {
        (self.send_elicitation)(context.id, request)
            .await
            .map(Into::into)
            .map_err(|err| rmcp::ErrorData::internal_error(err.to_string(), None))
    }

    async fn on_cancelled(
        &self,
        params: CancelledNotificationParam,
        _context: NotificationContext<RoleClient>,
    ) {
        info!(
            "MCP server cancelled request (request_id: {}, reason: {:?})",
            params.request_id, params.reason
        );
    }

    async fn on_progress(
        &self,
        params: ProgressNotificationParam,
        _context: NotificationContext<RoleClient>,
    ) {
        info!(
            "MCP server progress notification (token: {:?}, progress: {}, total: {:?}, message: {:?})",
            params.progress_token, params.progress, params.total, params.message
        );
    }

    async fn on_resource_updated(
        &self,
        params: ResourceUpdatedNotificationParam,
        _context: NotificationContext<RoleClient>,
    ) {
        info!("MCP server resource updated (uri: {})", params.uri);
    }

    async fn on_resource_list_changed(&self, _context: NotificationContext<RoleClient>) {
        info!("MCP server resource list changed");
    }

    async fn on_tool_list_changed(&self, _context: NotificationContext<RoleClient>) {
        info!("MCP server tool list changed");
    }

    async fn on_prompt_list_changed(&self, _context: NotificationContext<RoleClient>) {
        info!("MCP server prompt list changed");
    }

    fn get_info(&self) -> ClientInfo {
        self.client_info.clone()
    }

    async fn on_logging_message(
        &self,
        params: LoggingMessageNotificationParam,
        _context: NotificationContext<RoleClient>,
    ) {
        // Always tracing-log regardless of callback — useful for debugging.
        let logger_str = params.logger.as_deref();
        match params.level {
            LoggingLevel::Emergency
            | LoggingLevel::Alert
            | LoggingLevel::Critical
            | LoggingLevel::Error => {
                error!(
                    "MCP server log message (level: {:?}, logger: {:?}, data: {})",
                    params.level, logger_str, params.data
                );
            }
            LoggingLevel::Warning => {
                warn!(
                    "MCP server log message (level: {:?}, logger: {:?}, data: {})",
                    params.level, logger_str, params.data
                );
            }
            LoggingLevel::Notice | LoggingLevel::Info => {
                info!(
                    "MCP server log message (level: {:?}, logger: {:?}, data: {})",
                    params.level, logger_str, params.data
                );
            }
            LoggingLevel::Debug => {
                debug!(
                    "MCP server log message (level: {:?}, logger: {:?}, data: {})",
                    params.level, logger_str, params.data
                );
            }
        }

        self.invoke_logging_callback(params).await;
    }
}

impl LoggingClientHandler {
    /// Invoke `send_logging_message` if present.  Separated from the trait
    /// method so it can be called from tests without needing a live
    /// `NotificationContext`.
    async fn invoke_logging_callback(&self, params: LoggingMessageNotificationParam) {
        if let Some(callback) = &self.send_logging_message {
            if let Err(err) = callback(params).await {
                warn!("MCP notification callback failed: {err}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;

    use futures::FutureExt;
    use rmcp::model::ClientCapabilities;
    use rmcp::model::ClientInfo;
    use rmcp::model::Implementation;
    use rmcp::model::InitializeRequestParams;
    use rmcp::model::LoggingLevel;
    use rmcp::model::LoggingMessageNotificationParam;
    use rmcp::model::ProtocolVersion;
    use serde_json::json;

    use super::LoggingClientHandler;
    use crate::rmcp_client::SendElicitation;
    use crate::rmcp_client::SendLoggingMessage;

    fn stub_send_elicitation() -> SendElicitation {
        Box::new(|_id, _req| {
            async {
                Err(anyhow::anyhow!("stub: no elicitation expected"))
            }
            .boxed()
        })
    }

    fn stub_client_info() -> ClientInfo {
        InitializeRequestParams {
            meta: None,
            protocol_version: ProtocolVersion::V_2025_06_18,
            capabilities: ClientCapabilities::default(),
            client_info: Implementation {
                name: "test".to_string(),
                version: "0".to_string(),
                title: None,
                description: None,
                icons: None,
                website_url: None,
            },
        }
    }

    #[tokio::test]
    async fn logging_callback_is_invoked_when_set() {
        let fired: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let fired_clone = Arc::clone(&fired);

        let callback: SendLoggingMessage = Box::new(move |params: LoggingMessageNotificationParam| {
            let fired = Arc::clone(&fired_clone);
            async move {
                fired.lock().unwrap().push(params.data.to_string());
                Ok(())
            }
            .boxed()
        });

        let handler = LoggingClientHandler::new(
            stub_client_info(),
            stub_send_elicitation(),
            Some(callback),
        );

        handler
            .invoke_logging_callback(LoggingMessageNotificationParam {
                level: LoggingLevel::Info,
                logger: Some("test-logger".to_string()),
                data: json!("hello from server"),
            })
            .await;

        let recorded = fired.lock().unwrap().clone();
        assert_eq!(recorded, vec!["\"hello from server\""]);
    }

    #[tokio::test]
    async fn logging_callback_not_invoked_when_absent() {
        // Verifies that a handler without a callback does NOT invoke any
        // callback side-effect.  The test works by sharing the same counter
        // `Arc` with a Some-branch handler (to confirm the counter works) and
        // verifying it stays at zero when the None-branch handler is called.

        let call_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count_clone = Arc::clone(&call_count);
        let sentinel_callback: SendLoggingMessage = Box::new(move |_params| {
            let c = Arc::clone(&count_clone);
            async move {
                c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
            .boxed()
        });

        // Confirm the sentinel callback itself works.
        let handler_with_cb = LoggingClientHandler::new(
            stub_client_info(),
            stub_send_elicitation(),
            Some(sentinel_callback),
        );
        handler_with_cb
            .invoke_logging_callback(LoggingMessageNotificationParam {
                level: LoggingLevel::Debug,
                logger: None,
                data: json!("test"),
            })
            .await;
        assert_eq!(call_count.load(std::sync::atomic::Ordering::SeqCst), 1,
            "sentinel callback must be invoked when handler has Some(callback)");

        // Now use a None handler — the counter must NOT increment.
        let handler_no_cb = LoggingClientHandler::new(
            stub_client_info(),
            stub_send_elicitation(),
            /*send_logging_message*/ None,
        );
        handler_no_cb
            .invoke_logging_callback(LoggingMessageNotificationParam {
                level: LoggingLevel::Debug,
                logger: None,
                data: json!({ "key": "value" }),
            })
            .await;

        // If any callback was invoked, the counter would be 2.
        assert_eq!(
            call_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "no callback must be invoked when handler has None"
        );
    }
}
