use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    body::to_bytes,
    extract::{
        Request, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{Method, StatusCode},
    response::{IntoResponse, Response},
    routing::{any, get},
};
use feno_mcp_homeassistant::{Config, HomeAssistant};
use feno_plugin_sdk::{
    ToolPlugin,
    events::{Sep3415Error, Sep3415EventSource},
    testing::{assert_token_budget, spawn_tools_events},
};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::broadcast,
    task::JoinHandle,
    time::{sleep, timeout},
};

const TOKEN: &str = "mock-ha-token-only";
type RequestLog = Vec<(Method, String, Value)>;

#[derive(Clone)]
struct Mock {
    http: Arc<Mutex<RequestLog>>,
    events: broadcast::Sender<Frame>,
    connections: Arc<AtomicUsize>,
}

#[derive(Clone)]
enum Frame {
    Send(&'static str, Value),
    Disconnect,
}

struct Fixture {
    mock: Mock,
    url: String,
    server: JoinHandle<()>,
}

impl Fixture {
    async fn start() -> Self {
        let mock = Mock {
            http: Default::default(),
            events: broadcast::channel(64).0,
            connections: Default::default(),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/ha", listener.local_addr().unwrap());
        let app = Router::new()
            .route("/ha/api/websocket", get(ws))
            .fallback(any(rest))
            .with_state(mock.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { mock, url, server }
    }

    fn plugin(&self, domains: Option<&str>, sensitive: Option<&str>) -> HomeAssistant {
        HomeAssistant::new(Config::new(&self.url, TOKEN.into(), domains, sensitive, None).unwrap())
            .unwrap()
    }

    fn event(&self, kind: &'static str, data: Value) {
        assert!(self.mock.events.send(Frame::Send(kind, data)).is_ok());
    }

    fn state(&self, old: &str, new: &str) {
        self.event(
            "state_changed",
            json!({
                "entity_id":"binary_sensor.kitchen_leak",
                "old_state":{"state":old},"new_state":{"state":new}
            }),
        );
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn ws(State(mock): State<Mock>, upgrade: WebSocketUpgrade) -> Response {
    upgrade.on_upgrade(move |socket| websocket(mock, socket))
}

async fn send(socket: &mut WebSocket, payload: Value) {
    let _ = socket.send(Message::Text(payload.to_string().into())).await;
}

async fn websocket(mock: Mock, mut socket: WebSocket) {
    let mut events = mock.events.subscribe();
    send(&mut socket, json!({"type":"auth_required"})).await;
    let Some(Ok(Message::Text(auth))) = socket.recv().await else {
        return;
    };
    let auth: Value = serde_json::from_str(&auth).unwrap();
    assert_eq!(auth, json!({"type":"auth","access_token":TOKEN}));
    send(&mut socket, json!({"type":"auth_ok"})).await;
    mock.connections.fetch_add(1, Ordering::SeqCst);
    let mut subscriptions = std::collections::HashMap::new();
    loop {
        tokio::select! {
            message = socket.recv() => {
                let Some(Ok(Message::Text(message))) = message else { break };
                let request: Value = serde_json::from_str(&message).unwrap();
                let id = &request["id"];
                let response = match request["type"].as_str().unwrap() {
                    "subscribe_events" => {
                        subscriptions.insert(request["event_type"].as_str().unwrap().to_owned(), id.clone());
                        Value::Null
                    }
                    "ping" => {
                        send(&mut socket, json!({"id":id,"type":"pong"})).await;
                        continue;
                    }
                    "config/entity_registry/list" => json!([
                        {"entity_id":"sensor.temperature","device_id":"device","area_id":null},
                        {"entity_id":"sensor.open","area_id":"office"}
                    ]),
                    "config/area_registry/list" => json!([{"area_id":"office","name":"Home Office"}]),
                    "config/device_registry/list" => json!([{"id":"device","area_id":"office"}]),
                    "trace/list" => {
                        assert_eq!(request["item_id"], "1700000");
                        json!([
                            {"run_id":"newer","timestamp":{"start":"2026-01-02T02:00:00Z"}},
                            {"run_id":"older","timestamp":{"start":"2026-01-01T02:00:00Z"}}
                        ])
                    }
                    "trace/get" => {
                        assert_eq!(request["run_id"], "newer");
                        json!({
                            "last_step":"condition/0","script_execution":"failed_conditions",
                            "trace":{
                                "trigger/0":[{"changed_variables":{"trigger":{"platform":"state","entity_id":"sensor.open"}}}],
                                "condition/0":[{"result":{"result":false},"error":"synthetic failure"}]
                            }
                        })
                    }
                    "repairs/list_issues" => json!({"issues":[{"domain":"demo","issue_id":"test","severity":"error"}]}),
                    other => panic!("unexpected mock command {other}"),
                };
                send(&mut socket, json!({"id":id,"type":"result","success":true,"result":response})).await;
            }
            event = events.recv() => {
                match event {
                    Ok(Frame::Send(event, data)) => {
                        if let Some(id) = subscriptions.get(event) {
                            send(&mut socket, json!({"id":id,"type":"event","event":{"event_type":event,"data":data}})).await;
                        }
                    }
                    _ => break,
                }
            }
        }
    }
}

async fn rest(State(mock): State<Mock>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    assert_eq!(parts.headers["authorization"], format!("Bearer {TOKEN}"));
    let body = to_bytes(body, 32 * 1024).await.unwrap();
    let payload = serde_json::from_slice(&body).unwrap_or(Value::Null);
    mock.http
        .lock()
        .unwrap()
        .push((parts.method.clone(), parts.uri.to_string(), payload.clone()));
    let path = parts.uri.path();
    let query = parts.uri.query().unwrap_or_default();
    match (parts.method, path) {
        (Method::GET, "/ha/api/services") => axum::Json(json!([
            {"domain":"cover","services":{"open_cover":{}}},
            {"domain":"light","services":{"turn_on":{"response":{"optional":true}},"turn_off":{}}},
            {"domain":"weather","services":{"get_forecasts":{"response":{"optional":false}}}},
            {"domain":"homeassistant","services":{"stop":{}}}
        ]))
        .into_response(),
        (Method::GET, "/ha/api/states") => {
            let mut states = vec![
                json!({"entity_id":"sensor.temperature","state":"20","attributes":{"device_class":"temperature","unit_of_measurement":"°C","friendly_name":"Desk temperature","huge":"x".repeat(20_000)}}),
                json!({"entity_id":"sensor.open","state":"off","attributes":{"friendly_name":"Office window"}}),
            ];
            states.extend(
                (0..60).map(
                    |index| json!({"entity_id":format!("light.mock_{index:02}"),"state":"on"}),
                ),
            );
            axum::Json(states).into_response()
        }
        (Method::GET, "/ha/api/states/automation.example") => {
            axum::Json(json!({"attributes":{"id":"1700000"}})).into_response()
        }
        (Method::GET, path) if path.starts_with("/ha/api/history/period/") => {
            assert!(
                query.contains("minimal_response")
                    && query.contains("no_attributes")
                    && query.contains("filter_entity_id=")
            );
            axum::Json(json!([
                [{"entity_id":"sensor.temperature","state":"10","last_changed":"2026-01-01T10:00:00Z"},{"state":"20"},{"state":"30"}],
                [{"entity_id":"sensor.open","state":"off"},{"state":"off"},{"state":"on"}]
            ])).into_response()
        }
        (Method::GET, "/ha/api/error_log") => {
            format!("drop\nAuthorization: Bearer {TOKEN}\nsynthetic error\n").into_response()
        }
        (Method::POST, "/ha/api/template") => {
            assert_eq!(payload, json!({"template":"{{ 42 }}"}));
            format!("{TOKEN}{}", "é".repeat(8192)).into_response()
        }
        (Method::POST, "/ha/api/services/light/turn_on") => {
            assert!(query.starts_with("return_response"));
            axum::Json(json!({
                "changed_states":[{"entity_id":"light.office","attributes":{"private":"omit"}}],
                "service_response":{"sample":42}
            }))
            .into_response()
        }
        (Method::POST, "/ha/api/services/light/turn_off") => {
            assert!(query.is_empty());
            assert_eq!(payload, json!({"entity_id":["light.office"]}));
            axum::Json(json!([{"entity_id":"light.office","state":"off"}])).into_response()
        }
        (Method::POST, "/ha/api/services/weather/get_forecasts") => {
            assert_eq!(query, "return_response=");
            assert_eq!(
                payload,
                json!({"entity_id":["weather.office"],"type":"daily"})
            );
            axum::Json(json!({
                "changed_states":[],
                "service_response":{"weather.office":{"forecast":[{"condition":"sunny"}]}}
            }))
            .into_response()
        }
        (Method::POST, path) if path.starts_with("/ha/api/services/") => {
            assert!(query.is_empty());
            axum::Json(json!([])).into_response()
        }
        _ => (StatusCode::NOT_FOUND, "unexpected mock request").into_response(),
    }
}

#[tokio::test]
async fn ha_sensitive_domain_firewall_test() {
    let mock = Fixture::start().await;
    let plugin = mock.plugin(None, None);
    let call = "call_service";
    for (domain, service, target) in [
        ("lock", "unlock", "lock.front_door"),
        ("cover", "open_cover", "cover.garage_door"),
        ("cover", "open_cover", "cover.office_blinds"),
        (
            "alarm_control_panel",
            "alarm_disarm",
            "alarm_control_panel.home",
        ),
        ("siren", "turn_off", "siren.alarm"),
        ("valve", "open_valve", "valve.main"),
        ("switch", "turn_on", "lock.front_door"),
    ] {
        let err = plugin
            .call(
                call,
                json!({"domain":domain,"service":service,"target_entities":[target]}),
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("PERMISSION_DENIED_SENSITIVE_DOMAIN")
        );
    }
    for (domain, service) in [("homeassistant", "stop"), ("hassio", "host_shutdown")] {
        let err = plugin
            .call(
                call,
                json!({"domain":domain,"service":service,"target_entities":[]}),
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("PERMISSION_DENIED_SENSITIVE_DOMAIN")
        );
    }
    for id in [
        "all",
        "light.*",
        "light.a,lock.front_door",
        "light.a\n",
        "group.house",
        "light.office%2F..",
    ] {
        assert!(
            plugin
                .call(
                    call,
                    json!({"domain":"light","service":"turn_on","target_entities":[id]})
                )
                .await
                .is_err()
        );
    }
    for data in [
        json!({"entity_id":"lock.front_door"}),
        json!({"device_id":"123"}),
        json!({"area_id":"all"}),
        json!({"label_id":["entry"]}),
        json!({"floor_id":"downstairs"}),
        json!({"target":{"entity_id":"lock.front_door"}}),
        json!({"data":[{"ENTITY_ID":"lock.front_door"}]}),
        json!({"variables":{"runtime_target":"lock.front_door"}}),
        json!({"entities":{"lock.front_door":"unlocked"}}),
        json!({"group_members":["media_player.other"]}),
        json!({"unexpected_id":"lock.front_door"}),
    ] {
        let err = plugin.call(call, json!({
            "domain":"light","service":"turn_on","target_entities":["light.office"],"service_data":data
        })).await.unwrap_err();
        assert!(err.to_string().contains("PERMISSION_DENIED_TARGET"));
    }
    for args in [
        json!({"domain":"light","service":"../turn_on","target_entities":["light.office"]}),
        json!({"domain":"light","service":"turn_on","target_entities":[]}),
        json!({"domain":"light","service":"turn_on","target_entities":["light.office"],"area_id":"garage"}),
        json!({"domain":"scene","service":"apply","target_entities":["scene.entry"]}),
        json!({"domain":"script","service":"unsafe_script","target_entities":["script.other"]}),
    ] {
        assert!(plugin.call(call, args).await.is_err());
    }
    assert!(mock.mock.http.lock().unwrap().is_empty());

    let generic = mock.plugin(Some("homeassistant"), None);
    assert!(generic.call(call, json!({
        "domain":"homeassistant","service":"turn_on","target_entities":["script.unlisted"]
    })).await.unwrap_err().to_string().contains("PERMISSION_DENIED_DOMAIN"));
    let explicit = mock.plugin(Some("cover"), None);
    assert!(explicit.call(call,json!({
        "domain":"cover","service":"open_cover","target_entities":["cover.office_blinds"]
    })).await.unwrap_err().to_string().contains("PERMISSION_DENIED_SENSITIVE_DOMAIN"));
    assert!(mock.mock.http.lock().unwrap().is_empty());

    let plugin = mock.plugin(None, Some("cover.office_blinds"));
    for targets in [
        vec!["cover.garage_door"],
        vec!["cover.office_blinds", "cover.garage_door"],
    ] {
        assert!(
            plugin
                .call(
                    call,
                    json!({
                        "domain":"cover","service":"open_cover","target_entities":targets
                    })
                )
                .await
                .unwrap_err()
                .to_string()
                .contains("PERMISSION_DENIED_SENSITIVE_DOMAIN")
        );
    }
    assert!(mock.mock.http.lock().unwrap().is_empty());
    let result = plugin
        .call(
            call,
            json!({
                "domain":"cover","service":"open_cover","target_entities":["cover.office_blinds"]
            }),
        )
        .await
        .unwrap();
    assert_eq!(result["ok"], true);
    let requests = mock.mock.http.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1],
        (
            Method::POST,
            "/ha/api/services/cover/open_cover".into(),
            json!({"entity_id":["cover.office_blinds"]})
        )
    );
}

fn request(id: u64, method: &str, params: Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"method":method,"params":params})
}

#[tokio::test]
async fn ha_ws_hold_timer_sep3415_test() -> anyhow::Result<()> {
    let mock = Fixture::start().await;
    let mut mcp = spawn_tools_events(mock.plugin(None, None));
    let args = json!({"entity_glob":"binary_sensor.*_leak","to_state":"on","for_seconds":2});
    timeout(Duration::from_secs(10), async {
        mcp.initialize().await?;
        mcp.send(&request(
            1,
            "events/stream",
            json!({"name":"state.matched","arguments":args}),
        ))
        .await?;
        assert!(mcp.recv().await?.unwrap()["result"]["subscriptionId"].is_string());
        let initial = mcp.recv().await?.unwrap()["params"]["cursor"].clone();
        assert!(initial.is_string());

        mock.state("off", "on");
        sleep(Duration::from_millis(500)).await;
        mock.state("on", "off");
        assert!(
            timeout(Duration::from_millis(1800), mcp.recv())
                .await
                .is_err()
        );

        mock.state("off", "on");
        let frame = timeout(Duration::from_millis(2200), mcp.recv())
            .await??
            .unwrap();
        let event = &frame["params"]["occurrence"];
        assert_eq!(event["data"]["entity_id"], "binary_sensor.kitchen_leak");
        assert_eq!(event["data"]["to_state"], "on");
        assert_eq!(event["name"], "state.matched");
        mock.state("on", "on");
        mcp.send(&request(
            2,
            "events/poll",
            json!({
                "name":"state.matched","arguments":args,"cursor":initial
            }),
        ))
        .await?;
        loop {
            let frame = mcp.recv().await?.unwrap();
            if frame["id"] == 2 {
                let events = frame["result"]["events"].as_array().unwrap();
                assert_eq!(events.len(), 1);
                assert_eq!(events[0]["eventId"], event["eventId"]);
                break;
            }
            assert!(frame["params"].get("occurrence").is_none());
        }
        assert!(mock.mock.http.lock().unwrap().is_empty());
        mcp.shutdown().await
    })
    .await?
}

#[tokio::test]
async fn glob_only_hold_restarts_when_the_state_changes() {
    let mock = Fixture::start().await;
    let plugin = mock.plugin(None, None);
    let args = json!({"entity_glob":"binary_sensor.*","for_seconds":1});
    let initial = plugin
        .poll_events("state.matched", &args, None, None, 5)
        .await
        .unwrap();
    mock.state("idle", "first");
    sleep(Duration::from_millis(250)).await;
    mock.state("first", "second");
    let page = timeout(Duration::from_secs(3), async {
        loop {
            let page = plugin
                .poll_events("state.matched", &args, initial.cursor.as_deref(), None, 5)
                .await
                .unwrap();
            if !page.events.is_empty() {
                break page;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].data["from_state"], "first");
    assert_eq!(page.events[0].data["to_state"], "second");
}

#[tokio::test]
async fn stream_resume_preserves_an_unreported_reconnect_gap() -> anyhow::Result<()> {
    let mock = Fixture::start().await;
    let mut mcp = spawn_tools_events(mock.plugin(None, None));
    timeout(Duration::from_secs(8), async {
        mcp.initialize().await?;
        let args = json!({"entity_glob":"binary_sensor.*"});
        mcp.send(&request(
            1,
            "events/stream",
            json!({"name":"state.matched","arguments":args}),
        ))
        .await?;
        let first = mcp.recv().await?.unwrap()["result"]["subscriptionId"].clone();
        let active = mcp.recv().await?.unwrap();
        assert_eq!(active["params"]["subscriptionId"], first);
        let original = active["params"]["cursor"].clone();

        mock.mock.events.send(Frame::Disconnect).ok().unwrap();
        while mock.mock.connections.load(Ordering::SeqCst) < 2 {
            sleep(Duration::from_millis(10)).await;
        }
        // Bootstrapping a poll also waits for the renewed subscription ack.
        mcp.send(&request(
            2,
            "events/poll",
            json!({"name":"state.matched","arguments":args}),
        ))
        .await?;
        let poll = mcp.recv().await?.unwrap();
        assert_eq!(
            poll["id"], 2,
            "a push cursor must not advance across an unreported gap"
        );
        assert_ne!(poll["result"]["cursor"], original);

        mcp.send(&request(
            3,
            "events/stream",
            json!({
                "name":"state.matched","arguments":args,"cursor":original,
            }),
        ))
        .await?;
        let resumed = mcp.recv().await?.unwrap()["result"]["subscriptionId"].clone();
        assert!(resumed.is_string() && first.is_string() && resumed != first);
        let active = mcp.recv().await?.unwrap();
        assert_eq!(active["params"]["subscriptionId"], resumed);
        assert_eq!(active["params"]["cursor"], original);
        assert!(
            timeout(Duration::from_millis(100), mcp.recv())
                .await
                .is_err()
        );

        mock.state("off", "on");
        let mut subscriptions = Vec::new();
        while subscriptions.len() < 2 {
            let frame = mcp.recv().await?.unwrap();
            if frame["method"] == "notifications/events/event" {
                assert_eq!(frame["params"]["truncated"], true);
                assert_eq!(frame["params"]["occurrence"]["data"]["to_state"], "on");
                subscriptions.push(frame["params"]["subscriptionId"].clone());
            }
        }
        assert!(subscriptions.contains(&first) && subscriptions.contains(&resumed));
        mcp.shutdown().await
    })
    .await?
}

#[tokio::test]
async fn event_reconnect_cancels_holds_and_replays_filtered_events() {
    let mock = Fixture::start().await;
    let plugin = mock.plugin(None, None);
    let state = json!({"entity_glob":"binary_sensor.*","above":0.5,"for_seconds":1});
    let fail = json!({"entity_glob":"automation.*"});
    let repair = json!({"severity_min":"error"});
    let state_base = plugin
        .poll_events("state.matched", &state, None, None, 10)
        .await
        .unwrap()
        .cursor
        .unwrap();
    let failure_base = plugin
        .poll_events("automation.failed", &fail, None, None, 10)
        .await
        .unwrap()
        .cursor
        .unwrap();
    let repair_base = plugin
        .poll_events("repairs.issue_created", &repair, None, None, 10)
        .await
        .unwrap()
        .cursor
        .unwrap();
    mock.state("0", "1");
    mock.mock.events.send(Frame::Disconnect).ok().unwrap();
    timeout(Duration::from_secs(3), async {
        loop {
            if mock.mock.connections.load(Ordering::SeqCst) >= 2 {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    plugin
        .poll_events("state.matched", &state, None, None, 10)
        .await
        .unwrap();
    sleep(Duration::from_millis(600)).await;
    let gap = plugin
        .poll_events("state.matched", &state, Some(&state_base), None, 10)
        .await
        .unwrap();
    assert!(gap.truncated && gap.events.is_empty());
    assert!(matches!(
        plugin
            .poll_events("automation.failed", &fail, Some(&state_base), None, 10)
            .await,
        Err(Sep3415Error::InvalidCursor)
    ));

    mock.event("system_log_event", json!({"level":"ERROR","name":"homeassistant.components.automation.test","message":["failed"]}));
    mock.event(
        "repairs_issue_registry_updated",
        json!({"action":"create","domain":"demo","issue_id":"test"}),
    );
    for (name, args, cursor, key, expected) in [
        (
            "automation.failed",
            &fail,
            &failure_base,
            "entity_id",
            "automation.test",
        ),
        (
            "repairs.issue_created",
            &repair,
            &repair_base,
            "severity",
            "error",
        ),
    ] {
        timeout(Duration::from_secs(3), async {
            loop {
                let page = plugin
                    .poll_events(name, args, Some(cursor), None, 1)
                    .await
                    .unwrap();
                if let Some(event) = page.events.first() {
                    assert!(page.truncated);
                    assert_eq!(event.data[key], expected);
                    let next = plugin
                        .poll_events(name, args, page.cursor.as_deref(), None, 1)
                        .await
                        .unwrap();
                    assert!(next.events.is_empty());
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn automation_failures_use_ha_logger_and_message_without_entity_id() {
    let mock = Fixture::start().await;
    let plugin = mock.plugin(None, None);
    let args = json!({});
    let initial = plugin
        .poll_events("automation.failed", &args, None, None, 10)
        .await
        .unwrap();
    for data in [
        json!({"name":"homeassistant.components.light","level":"ERROR","message":["Unrelated to automation.ignore_me"]}),
        json!({"name":"homeassistant.components.automation.kitchen_leak","level":"ERROR",
               "source":["helpers/script.py",2070],
               "message":["Kitchen leak: Error executing script. Unexpected error for call_service at pos 1: failed"],
               "exception":"HomeAssistantError: failed","count":1}),
        json!({"name":"homeassistant.components.automation","level":"ERROR",
               "source":["components/automation/entity.py",544],
               "message":["Unexpected error while checking conditions of automation automation.side_door"],
               "exception":"TemplateError: failed","count":1}),
        json!({"name":"homeassistant.components.script.notify_owner","level":"CRITICAL",
               "message":["Notify owner: Error executing script. Invalid data for call_service"],"count":1}),
    ] {
        mock.event("system_log_event", data);
    }
    let page = timeout(Duration::from_secs(3), async {
        loop {
            let page = plugin
                .poll_events(
                    "automation.failed",
                    &args,
                    initial.cursor.as_deref(),
                    None,
                    10,
                )
                .await
                .unwrap();
            if page.events.len() >= 3 {
                break page;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let entities: Vec<_> = page
        .events
        .iter()
        .map(|event| event.data["entity_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        entities,
        [
            "automation.kitchen_leak",
            "automation.side_door",
            "script.notify_owner"
        ]
    );
    assert_eq!(page.events[1].data["exception"], "TemplateError: failed");
}

#[tokio::test]
async fn calls_no_response_and_required_response_services_once() -> anyhow::Result<()> {
    let mock = Fixture::start().await;
    let plugin = mock.plugin(Some("light,weather"), None);
    let no_response = plugin
        .call(
            "call_service",
            json!({
                "domain":"light","service":"turn_off","target_entities":["light.office"]
            }),
        )
        .await?;
    assert_eq!(no_response["changed_entities"], json!(["light.office"]));
    assert!(no_response["response"].is_null());
    let required = plugin
        .call(
            "call_service",
            json!({
                "domain":"weather","service":"get_forecasts","target_entities":["weather.office"],
                "service_data":{"type":"daily"}
            }),
        )
        .await?;
    assert_eq!(
        required["response"]["weather.office"]["forecast"][0]["condition"],
        "sunny"
    );
    let calls = mock.mock.http.lock().unwrap();
    let posts: Vec<_> = calls
        .iter()
        .filter(|(method, _, _)| method == Method::POST)
        .map(|(_, path, _)| path.as_str())
        .collect();
    assert_eq!(
        posts,
        [
            "/ha/api/services/light/turn_off",
            "/ha/api/services/weather/get_forecasts?return_response="
        ]
    );
    Ok(())
}

#[tokio::test]
async fn tool_schema_and_rest_ws_contracts() -> anyhow::Result<()> {
    let mock = Fixture::start().await;
    let plugin = mock.plugin(None, None);
    assert_token_budget(&plugin, 1000);
    assert_token_budget(&plugin, 900);
    assert_eq!(plugin.tools().len(), 7);
    let result = plugin
        .call(
            "search_entities",
            json!({"area":"HOME OFFICE","device_class":"temperature"}),
        )
        .await?;
    assert_eq!(result["count"], 1);
    assert!(
        result["markdown"]
            .as_str()
            .unwrap()
            .contains("sensor.temperature | Home Office | 20 | °C")
    );
    assert_eq!(
        plugin
            .call("search_entities", json!({"domain":"light","limit":50}))
            .await?["count"],
        50
    );
    let history = plugin
        .call(
            "get_entity_history",
            json!({"entity_ids":["sensor.temperature","sensor.open"]}),
        )
        .await?;
    assert_eq!(history["entities"][0]["mean"], 20.0);
    assert_eq!(history["entities"][0]["min"], 10.0);
    assert_eq!(history["entities"][0]["max"], 30.0);
    assert_eq!(history["entities"][0]["current"], 30.0);
    assert_eq!(history["entities"][1]["transitions_count"], 1);
    assert_eq!(history["entities"][1]["timeline"][1][1], "on");
    let diagnostics = plugin
        .call(
            "get_error_log_and_traces",
            json!({"automation_id":"automation.example","tail_lines":2}),
        )
        .await?;
    assert!(
        diagnostics["error_log"]
            .as_str()
            .unwrap()
            .contains("[REDACTED]")
    );
    assert!(!diagnostics["error_log"].as_str().unwrap().contains("drop"));
    assert_eq!(diagnostics["trace"]["trigger"]["platform"], "state");
    assert_eq!(
        diagnostics["trace"]["failed_condition"]["path"],
        "condition/0"
    );
    assert_eq!(diagnostics["trace"]["exception"], "synthetic failure");
    let template = plugin
        .call("render_template", json!({"template":"{{ 42 }}"}))
        .await?;
    assert!(template["output"].as_str().unwrap().len() <= 8192);
    assert!(!template["output"].as_str().unwrap().contains(TOKEN));
    let service = plugin.call("call_service", json!({"domain":"light","service":"turn_on","target_entities":["light.office"],"service_data":{"brightness":128}})).await?;
    assert_eq!(service["response"]["sample"], 42);
    assert_eq!(service["changed_entities"], json!(["light.office"]));
    plugin
        .call(
            "manage_automation",
            json!({"entity_id":"automation.example","action":"trigger"}),
        )
        .await?;
    plugin
        .call(
            "send_notification",
            json!({
                "target_service":"notify.mobile_app_test","title":"Title","message":"Body",
                "tag":"ticket","actions":[{"action":"VIEW","title":"View"}]
            }),
        )
        .await?;
    plugin.call("send_notification", json!({
        "target_service":"persistent_notification.create","title":"Title","message":"Body","tag":"ticket"
    })).await?;
    let calls = mock.mock.http.lock().unwrap();
    assert_eq!(
        calls[calls.len() - 3].2,
        json!({"entity_id":"automation.example","skip_condition":false})
    );
    assert_eq!(
        calls[calls.len() - 2].2,
        json!({"title":"Title","message":"Body","data":{"tag":"ticket","actions":[{"action":"VIEW","title":"View"}]}})
    );
    assert_eq!(
        calls[calls.len() - 1].2,
        json!({"title":"Title","message":"Body","notification_id":"ticket"})
    );
    Ok(())
}
