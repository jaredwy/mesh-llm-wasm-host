use async_trait::async_trait;
use mesh_llm_wasm_host::host::mesh_llm::plugin::{
    inference::{CompletionRequest, CompletionResponse},
    mcp_client::{ToolCallRequest, ToolCallResponse, ToolDescriptor},
    status::StatusSnapshot,
    types::PluginError,
};
use mesh_llm_wasm_host::host::HostBackend;

pub struct NullBackend;

fn nope<T>() -> Result<T, PluginError> {
    Err(PluginError::Internal("not used".into()))
}

#[async_trait]
impl HostBackend for NullBackend {
    async fn call_mcp_tool(&self, _: &str, _: ToolCallRequest) -> Result<ToolCallResponse, PluginError> { nope() }
    async fn read_mcp_resource(&self, _: &str, _: &str) -> Result<Vec<u8>, PluginError> { nope() }
    async fn list_all_mcp_tools(&self) -> Result<Vec<ToolDescriptor>, PluginError> { nope() }
    async fn chat_complete(&self, _: &str, _: CompletionRequest) -> Result<CompletionResponse, PluginError> { nope() }
    async fn list_all_models(&self) -> Result<Vec<String>, PluginError> { nope() }
    async fn publish_status(&self, _: &str, _: StatusSnapshot) -> Result<(), PluginError> { nope() }
    async fn clear_status(&self, _: &str) -> Result<(), PluginError> { nope() }
}
