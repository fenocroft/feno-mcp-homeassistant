mod config;
mod events;
mod rest_client;
mod tools;
mod ws_client;

use std::sync::Arc;

pub use config::Config;
use events::EventHub;
use rest_client::RestClient;
pub use tools::tool_definitions;
use ws_client::WsClient;

pub struct HomeAssistant {
    config: Arc<Config>,
    rest: RestClient,
    ws: WsClient,
    events: Arc<EventHub>,
}

impl HomeAssistant {
    pub fn new(config: Config) -> anyhow::Result<Self> {
        let config = Arc::new(config);
        let rest = RestClient::new(&config)?;
        let events = Arc::new(EventHub::new(config.clone())?);
        let ws = WsClient::spawn(config.clone(), events.clone())?;
        Ok(Self {
            config,
            rest,
            ws,
            events,
        })
    }
}
