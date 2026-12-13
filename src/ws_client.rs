use std::{collections::HashMap, sync::Arc};

use anyhow::{Context, Result, anyhow, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use serde_json::{Value, json};
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Duration, Instant, timeout},
};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};

use crate::{
    config::{Config, MAX_BODY, TIMEOUT},
    events::{EventHub, Kind, UPSTREAM_EVENTS},
};

const COMMANDS: usize = 32;
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const HEARTBEAT: Duration = Duration::from_secs(20);
const PONG_TIMEOUT: Duration = Duration::from_secs(10);
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct Command {
    request: Value,
    reply: oneshot::Sender<Result<Value>>,
}

enum InFlight {
    Request(oneshot::Sender<Result<Value>>),
    Repair { data: Value, deadline: Instant },
}

pub(crate) struct WsClient {
    commands: mpsc::Sender<Command>,
    worker: JoinHandle<()>,
}

impl Drop for WsClient {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

impl WsClient {
    pub(crate) fn spawn(config: Arc<Config>, events: Arc<EventHub>) -> Result<Self> {
        let connector = tls_connector(&config)?;
        let (commands, rx) = mpsc::channel(COMMANDS);
        let worker = tokio::runtime::Handle::try_current()
            .context("a Tokio runtime is required")?
            .spawn(run(config, connector, events, rx));
        Ok(Self { commands, worker })
    }

    pub(crate) async fn request(&self, request: Value) -> Result<Value> {
        let (reply, result) = oneshot::channel();
        timeout(TIMEOUT, async {
            self.commands
                .send(Command { request, reply })
                .await
                .context("Home Assistant WebSocket stopped")?;
            result
                .await
                .context("Home Assistant WebSocket disconnected")?
        })
        .await
        .context("Home Assistant WebSocket command timed out")?
    }
}

fn tls_connector(config: &Config) -> Result<Connector> {
    let mut roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(pem) = &config.ca {
        let certificates: Vec<_> = CertificateDer::pem_slice_iter(pem)
            .collect::<std::result::Result<_, _>>()
            .context("invalid HA_CA_CERT_PATH")?;
        ensure!(
            !certificates.is_empty(),
            "HA_CA_CERT_PATH contains no certificates"
        );
        for certificate in certificates {
            roots
                .add(certificate)
                .context("invalid HA_CA_CERT_PATH certificate")?;
        }
    }
    #[allow(
        deprecated,
        reason = "ring keeps the Linux musl build independent of AWS-LC tooling"
    )]
    let provider = rustls::crypto::ring::default_provider();
    let tls = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Connector::Rustls(Arc::new(tls)))
}

async fn run(
    config: Arc<Config>,
    connector: Connector,
    events: Arc<EventHub>,
    mut commands: mpsc::Receiver<Command>,
) {
    let mut backoff = Duration::from_millis(500);
    loop {
        match timeout(TIMEOUT, connect(&config, connector.clone())).await {
            Ok(Ok(socket)) => {
                let connected = Instant::now();
                if let Err(error) = session(socket, &events, &mut commands).await {
                    tracing::debug!(reason = %error, "Home Assistant WebSocket disconnected");
                }
                events.disconnected();
                if connected.elapsed() >= HEARTBEAT + PONG_TIMEOUT {
                    backoff = Duration::from_millis(500);
                }
            }
            Ok(Err(error)) => {
                tracing::debug!(reason = %error, "Home Assistant WebSocket connection failed")
            }
            Err(_) => tracing::debug!("Home Assistant WebSocket connection timed out"),
        }
        if commands.is_closed() {
            return;
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}

async fn connect(config: &Config, connector: Connector) -> Result<Socket> {
    let mut url = config.url.join("api/websocket")?;
    let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
    url.set_scheme(scheme)
        .map_err(|()| anyhow!("invalid Home Assistant WebSocket URL"))?;
    let limits = WebSocketConfig::default()
        .max_message_size(Some(MAX_BODY))
        .max_frame_size(Some(MAX_BODY));
    let (mut socket, _) =
        connect_async_tls_with_config(url.as_str(), Some(limits), true, Some(connector))
            .await
            .map_err(|_| anyhow!("WebSocket handshake failed"))?;
    let required = read_auth(&mut socket).await?;
    ensure!(
        required["type"] == "auth_required",
        "unexpected WebSocket auth handshake"
    );
    send(
        &mut socket,
        &json!({"type":"auth","access_token":config.token}),
    )
    .await?;
    let result = read_auth(&mut socket).await?;
    ensure!(
        result["type"] == "auth_ok",
        "WebSocket authentication rejected"
    );
    Ok(socket)
}

async fn read_auth(socket: &mut Socket) -> Result<Value> {
    while let Some(frame) = socket.next().await {
        match frame.map_err(|_| anyhow!("WebSocket auth read failed"))? {
            Message::Text(text) => {
                return serde_json::from_str(&text).context("invalid WebSocket auth response");
            }
            Message::Ping(_) => flush(socket).await?,
            Message::Close(_) => break,
            _ => {}
        }
    }
    bail!("WebSocket closed during authentication")
}

async fn send(socket: &mut Socket, value: &Value) -> Result<()> {
    timeout(
        IO_TIMEOUT,
        socket.send(Message::Text(value.to_string().into())),
    )
    .await
    .context("WebSocket write timed out")?
    .map_err(|_| anyhow!("WebSocket write failed"))
}

async fn flush(socket: &mut Socket) -> Result<()> {
    timeout(IO_TIMEOUT, socket.flush())
        .await
        .context("WebSocket flush timed out")?
        .map_err(|_| anyhow!("WebSocket flush failed"))
}

fn subscription(id: u64) -> Option<Kind> {
    match id {
        1 => Some(Kind::State),
        2 => Some(Kind::Failure),
        3 => Some(Kind::Repair),
        _ => None,
    }
}

async fn session(
    socket: Socket,
    events: &EventHub,
    commands: &mut mpsc::Receiver<Command>,
) -> Result<()> {
    let mut socket = socket;
    for (index, event) in UPSTREAM_EVENTS.into_iter().enumerate() {
        send(
            &mut socket,
            &json!({"id":index + 1,"type":"subscribe_events","event_type":event}),
        )
        .await?;
    }
    let mut pending = HashMap::new();
    let mut subscribed = [false; 3];
    let mut id = UPSTREAM_EVENTS.len() as u64;
    let mut pong_id = None;
    let mut heartbeat = Instant::now() + TIMEOUT;
    loop {
        tokio::select! {
            frame = socket.next() => {
                let Some(frame) = frame else { break };
                match frame.map_err(|_| anyhow!("WebSocket read failed"))? {
                    Message::Text(text) => {
                        let message: Value = serde_json::from_str(&text).context("invalid WebSocket frame")?;
                        let Some(reply_id) = message["id"].as_u64() else { continue };
                        match message["type"].as_str() {
                            Some("result") => {
                                let success = message["success"] == true;
                                if let Some(kind) = subscription(reply_id) {
                                    subscribed[kind as usize] = true;
                                    events.subscription_result(kind, success);
                                } else if let Some(request) = pending.remove(&reply_id) {
                                    finish(events, request, message, success);
                                }
                            }
                            Some("event") => {
                                let Some(kind) = subscription(reply_id) else { continue };
                                let frame = &message["event"];
                                if frame["event_type"] != UPSTREAM_EVENTS[kind as usize] {
                                    continue;
                                }
                                let data = &frame["data"];
                                if kind == Kind::Repair && !events.has_filters(kind) {
                                    continue;
                                }
                                if kind == Kind::Repair && data["action"] == "create" && data["severity"].is_null()
                                    && data["domain"].as_str().is_some_and(|value| value.len() <= 128)
                                    && data["issue_id"].as_str().is_some_and(|value| value.len() <= 255)
                                    && pending.len() < COMMANDS {
                                    id += 1;
                                    send(&mut socket, &json!({"id":id,"type":"repairs/list_issues"})).await?;
                                    let data = json!({"action":"create","domain":data["domain"],"issue_id":data["issue_id"]});
                                    pending.insert(id, InFlight::Repair { data, deadline: Instant::now() + TIMEOUT });
                                } else {
                                    events.ingest(kind, data);
                                }
                            }
                            Some("pong") if pong_id == Some(reply_id) => {
                                pong_id = None;
                                heartbeat = Instant::now() + HEARTBEAT;
                            }
                            _ => {}
                        }
                    }
                    Message::Ping(_) => flush(&mut socket).await?,
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            command = commands.recv() => {
                let Some(Command { mut request, reply }) = command else { return Ok(()) };
                pending.retain(|_, request| !matches!(request, InFlight::Request(reply) if reply.is_closed()));
                if reply.is_closed() {
                    continue;
                }
                if pending.len() >= COMMANDS {
                    let _ = reply.send(Err(anyhow!("Home Assistant WebSocket is busy")));
                    continue;
                }
                id += 1;
                request["id"] = json!(id);
                send(&mut socket, &request).await?;
                pending.insert(id, InFlight::Request(reply));
            }
            _ = tokio::time::sleep_until(heartbeat) => {
                ensure!(subscribed.iter().all(|ack| *ack), "WebSocket subscriptions timed out");
                ensure!(pong_id.is_none(), "WebSocket heartbeat timed out");
                pending.retain(|_, request| match request {
                    InFlight::Request(reply) => !reply.is_closed(),
                    InFlight::Repair { data, deadline } if *deadline <= Instant::now() => {
                        events.ingest(Kind::Repair, data);
                        false
                    }
                    InFlight::Repair { .. } => true,
                });
                id += 1;
                send(&mut socket, &json!({"id":id,"type":"ping"})).await?;
                pong_id = Some(id);
                heartbeat = Instant::now() + PONG_TIMEOUT;
            }
            _ = events.wait_for_hold_deadline() => events.flush_holds(),
        }
    }
    Ok(())
}

fn finish(events: &EventHub, request: InFlight, mut message: Value, success: bool) {
    match request {
        InFlight::Request(reply) => {
            let result = if success {
                Ok(message["result"].take())
            } else {
                Err(anyhow!("Home Assistant rejected the WebSocket command"))
            };
            let _ = reply.send(result);
        }
        InFlight::Repair { mut data, .. } => {
            if success
                && let Some(issues) = message["result"]["issues"].as_array()
                && let Some(issue) = issues.iter().find(|issue| {
                    issue["domain"] == data["domain"] && issue["issue_id"] == data["issue_id"]
                })
            {
                data["severity"] = issue["severity"].clone();
            }
            events.ingest(Kind::Repair, &data);
        }
    }
}
