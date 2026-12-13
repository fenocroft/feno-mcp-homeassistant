use feno_mcp_homeassistant::{Config, HomeAssistant, tool_definitions};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if feno_plugin_sdk::handle_tools_json(tool_definitions)? {
        return Ok(());
    }
    feno_plugin_sdk::init_tracing();
    feno_plugin_sdk::serve_tools_events(HomeAssistant::new(Config::from_env()?)?).await
}
