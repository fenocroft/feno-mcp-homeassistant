# feno-mcp-homeassistant

A stdio MCP server for Home Assistant OS, Container, or Core. It combines the REST API with a persistent authenticated WebSocket for entity metadata, automation traces, and live SEP-3415 events.

## Build and configure

```sh
CARGO_BUILD_JOBS=3 cargo test --locked
CARGO_BUILD_JOBS=3 cargo build --release --locked
./target/release/feno-mcp-homeassistant --tools-json
```

`--tools-json` prints the seven tool definitions without reading credentials or connecting to Home Assistant. The release workflow builds static, rustls-only Linux binaries for x86-64 and AArch64 and packages `.deb`, `.rpm`, and `.tar.zst` assets.

| Environment variable | Meaning |
| --- | --- |
| `HA_URL` | Required. Home Assistant HTTP(S) base URL; `/api/websocket` becomes `ws:` or `wss:` automatically. A reverse-proxy path prefix is supported. Use HTTPS outside a trusted local connection. |
| `HA_TOKEN` | Required. Long-Lived Access Token. Registry, trace and restricted event APIs can require an administrator account. |
| `HA_ALLOW_DOMAINS` | Optional comma-separated service domains. Default: `light,switch,climate,fan,media_player,scene,script,automation,notify,input_boolean,input_select,input_number,vacuum`. An empty value disables ordinary writes. |
| `HA_ALLOW_SENSITIVE_ENTITIES` | Optional comma-separated, case-sensitive entity globs or domain selectors. Empty by default. `cover.office_blinds` enables only that cover; `cover` or `cover.*` enables every cover. Exact service selectors such as `homeassistant.stop` enable that host command. |
| `HA_CA_CERT_PATH` | Optional path to a PEM root CA bundle, added to the public roots for both REST and WebSocket TLS. |

Example `fenod.toml` excerpts to merge into an existing agent:

```toml
[mcp_plugins.homeassistant]
transport = "stdio"
command = "/usr/bin/feno-mcp-homeassistant"
env_passthrough = ["HA_URL", "HA_ALLOW_DOMAINS", "HA_ALLOW_SENSITIVE_ENTITIES", "HA_CA_CERT_PATH"]
call_timeout_ms = 45000
max_output_bytes = 65536

[mcp_plugins.homeassistant.env_from_host]
HA_TOKEN = "HA_TOKEN"

[[agents.mcp]]
plugin = "homeassistant"
expose_tools = ["search_entities", "get_entity_history", "get_error_log_and_traces", "render_template", "call_service", "manage_automation", "send_notification"]
readonly_tools = ["search_entities", "get_entity_history", "get_error_log_and_traces", "render_template"]

[agents.policy]
require_approval = ["mcp.homeassistant.call_service", "mcp.homeassistant.manage_automation", "mcp.homeassistant.send_notification"]

[[agents.mcp_events]]
plugin = "homeassistant"
event = "state.matched"
arguments = { entity_glob = "binary_sensor.*_leak", to_state = "on", for_seconds = 30 }
delivery = "push"
max_run_mode = "readonly"
```

## Tools

| Tool | Behavior |
| --- | --- |
| `search_entities` | Joins live state and entity, device and area registry metadata; returns Markdown with at most 50 compact rows (default 30). Filters: `domain`, `area`, `device_class`, `state_filter`, and `query` (case-insensitive substring of entity ID or name). |
| `get_entity_history` | Accepts up to eight `entity_ids` and `hours_back` (default 24, max 168). Summarizes numeric samples and returns the latest 48 timeline entries for discrete states. |
| `get_error_log_and_traces` | Tails `tail_lines` (default 100, max 250). With `automation_id` (a configured ID or `automation.*` entity ID), returns the latest completed run's trigger, failed condition, last step and exception when available. YAML automations need an `id` for traces. |
| `render_template` | Evaluates a Jinja template using `/api/template`, with up to 8 KiB of output. |
| `call_service` | Validates `domain`, `service`, `target_entities` and optional `service_data` before accessing REST. Requests a response only when Home Assistant advertises support, and compacts changed states to entity IDs. A timed-out write may have executed; the plugin does not retry it. |
| `manage_automation` | `trigger` (checks configured conditions), `enable`, `disable`, or `reload_all`. Provide a concrete `automation.*` entity ID; reload intentionally acts on all automations. |
| `send_notification` | Sends `title`, `message`, an optional replacement `tag`, and optional Companion App `actions` to a named `notify.*` service (default `notify.notify`). Use `persistent_notification.create` for persistent notifications; actions are only supported for Companion App services. |

### Write firewall

`lock`, `alarm_control_panel`, `cover`, `valve`, `siren`, `homeassistant.stop`, and `hassio.host_shutdown` are blocked unless explicitly enabled in `HA_ALLOW_SENSITIVE_ENTITIES`, including when `HA_ALLOW_DOMAINS` names the sensitive domain. The host stop/shutdown services take an empty `target_entities` list. Other service calls require concrete entity IDs, reject groups, wildcards, `all`, area/device/floor/label selectors and nested targeting or executable fields in `service_data`. The only entity selector the plugin forwards is built from `target_entities`. Scene calls are limited to `scene.turn_on`; configured scripts are invoked with `script.turn_on` and an explicit `script.*` target.

The firewall controls direct MCP service targets. A configured automation, scene, script, template entity or custom integration can itself act on other devices. Treat those configurations as trusted code and leave their domains out of `HA_ALLOW_DOMAINS` if they can perform writes beyond the intended scope. Approval for all three write tools is configured in `fenod`.

## SEP-3415 events

`events/stream` pushes occurrences as they arrive over the WebSocket. `events/poll` reads the same in-process replay buffer; it does not query Home Assistant. A cursorless request starts at the current watermark.

| Event | Filters and source |
| --- | --- |
| `state.matched` | Required `entity_glob`, optional `to_state`, exclusive `above`/`below` numeric thresholds, and `for_seconds` (max 86,400). A positive hold starts on a newly observed match, survives updates that still match, and is cancelled if the state stops matching or the socket disconnects. With no state or threshold filter, the new state itself must stay unchanged. Holds do not backfill at bootstrap or reconnect. |
| `automation.failed` | Optional `entity_glob`; matches error or critical `system_log_event` entries attributable to an `automation.*` or `script.*` entity. Requires `system_log.fire_event: true`; failures without an identifiable entity are omitted. |
| `repairs.issue_created` | Optional `severity_min`: `warning`, `error`, or `critical`. Uses `repairs_issue_registry_updated` create events and looks up severity with `repairs/list_issues` when needed. Issues whose severity is unavailable only reach subscriptions without the minimum filter. |

Home Assistant disables system log events by default. Enable them in `configuration.yaml` and restart Home Assistant before subscribing to `automation.failed`:

```yaml
system_log:
  fire_event: true
```

A successful WebSocket subscription does not verify this setting. When it is enabled, the plugin can identify an entity from its Home Assistant logger (for example, `homeassistant.components.automation.kitchen_leak`) or from an explicit `automation.*`/`script.*` ID in a message from a shared automation or script logger.

The WebSocket reconnects with backoff. Home Assistant does not replay missed bus events; a reconnect or buffer overflow is surfaced as a truncated poll page or on the next pushed occurrence. A push stream keeps advertising its pre-gap cursor until that occurrence is delivered, so a client reconnecting in the meantime can still observe the gap. Replay retains up to 256 entries per filter, with up to 64 filter registrations. Inactive filters can be reclaimed after 30 minutes; signed cursors are scoped to the event/filter and expire at process restart. REST payloads and WebSocket messages are each capped at 8 MiB. Tests use only local synthetic REST and WebSocket endpoints.
