use std::collections::{HashMap, VecDeque};

use anyhow::{Context, Result, bail, ensure};
use feno_plugin_sdk::ToolPlugin;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};

use crate::{
    Config, HomeAssistant,
    config::{checked_data, entity_domain, slug},
    rest_client::prefix,
};

pub fn tool_definitions() -> Vec<Value> {
    let string = json!({"type":"string"});
    let tool = |name: &str,
                description: &str,
                read_only: bool,
                properties: Value,
                required: &[&str]| {
        let mut schema =
            json!({"type":"object","properties":properties,"additionalProperties":false});
        if !required.is_empty() {
            schema["required"] = json!(required);
        }
        json!({"name":name,"description":description,"inputSchema":schema,"annotations":{"readOnlyHint":read_only}})
    };
    vec![
        tool(
            "search_entities",
            "Find live entities by metadata or state.",
            true,
            json!({
                "domain":string,"area":string,"device_class":string,"state_filter":string,"query":string,
                "limit":{"type":"integer","minimum":1,"maximum":50,"default":30}
            }),
            &[],
        ),
        tool(
            "get_entity_history",
            "Summarize readings and state changes.",
            true,
            json!({
                "entity_ids":{"type":"array","items":string,"minItems":1,"maxItems":8},
                "hours_back":{"type":"integer","minimum":1,"maximum":168,"default":24}
            }),
            &["entity_ids"],
        ),
        tool(
            "get_error_log_and_traces",
            "Tail errors and inspect an automation run.",
            true,
            json!({
                "automation_id":string,"tail_lines":{"type":"integer","minimum":1,"maximum":250,"default":100}
            }),
            &[],
        ),
        tool(
            "render_template",
            "Evaluate a Home Assistant Jinja template.",
            true,
            json!({"template":string}),
            &["template"],
        ),
        tool(
            "call_service",
            "Call an allowed service with explicit targets.",
            false,
            json!({
                "domain":string,"service":string,"target_entities":{"type":"array","items":string,"maxItems":50},
                "service_data":{"type":"object"}
            }),
            &["domain", "service", "target_entities"],
        ),
        tool(
            "manage_automation",
            "Control a configured automation.",
            false,
            json!({
                "entity_id":string,"action":{"type":"string","enum":["trigger","enable","disable","reload_all"]}
            }),
            &["entity_id", "action"],
        ),
        tool(
            "send_notification",
            "Send a mobile or persistent notification.",
            false,
            json!({
                "target_service":{"type":"string","default":"notify"},"title":string,"message":string,"tag":string,
                "actions":{"type":"array","items":{"type":"object","properties":{"action":string,"title":string},"required":["action","title"]}}
            }),
            &["title", "message"],
        ),
    ]
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Search {
    domain: Option<String>,
    area: Option<String>,
    device_class: Option<String>,
    state_filter: Option<String>,
    query: Option<String>,
    limit: Option<u8>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct History {
    entity_ids: Vec<String>,
    hours_back: Option<u16>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Diagnostics {
    automation_id: Option<String>,
    tail_lines: Option<u16>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Template {
    template: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Service {
    domain: String,
    service: String,
    target_entities: Vec<String>,
    service_data: Option<Map<String, Value>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum AutomationAction {
    Trigger,
    Enable,
    Disable,
    ReloadAll,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Automation {
    entity_id: String,
    action: AutomationAction,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct NotificationAction {
    action: String,
    title: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Notification {
    target_service: Option<String>,
    title: String,
    message: String,
    tag: Option<String>,
    actions: Option<Vec<NotificationAction>>,
}

fn parse<T: DeserializeOwned>(value: Value) -> Result<T> {
    // Avoid echoing user-supplied data in deserialization errors.
    serde_json::from_value(value).map_err(|_| anyhow::anyhow!("invalid tool arguments"))
}

fn bounded(value: Option<u16>, default: u16, max: u16) -> Result<usize> {
    let value = value.unwrap_or(default);
    ensure!(
        (1..=max).contains(&value),
        "expected an integer between 1 and {max}"
    );
    Ok(usize::from(value))
}

#[feno_plugin_sdk::async_trait]
impl ToolPlugin for HomeAssistant {
    fn tools(&self) -> Vec<Value> {
        tool_definitions()
    }

    async fn call(&self, name: &str, args: Value) -> Result<Value> {
        match name {
            "search_entities" => self.search(parse(args)?).await,
            "get_entity_history" => self.history(parse(args)?).await,
            "get_error_log_and_traces" => self.diagnostics(parse(args)?).await,
            "render_template" => {
                let Template { template } = parse(args)?;
                ensure!(template.len() <= 16 * 1024, "template exceeds 16 KiB");
                Ok(json!({"output":self.rest.template(&self.config, &template).await?}))
            }
            "call_service" => self.call_service(parse(args)?).await,
            "manage_automation" => self.automation(parse(args)?).await,
            "send_notification" => self.notify(parse(args)?).await,
            _ => bail!("unknown tool"),
        }
    }
}

impl HomeAssistant {
    async fn search(&self, args: Search) -> Result<Value> {
        let limit = bounded(args.limit.map(u16::from), 30, 50)?;
        for filter in [
            &args.domain,
            &args.area,
            &args.device_class,
            &args.state_filter,
            &args.query,
        ] {
            ensure!(
                filter.as_ref().is_none_or(|value| value.len() <= 255),
                "search filter exceeds 255 bytes"
            );
        }
        let query = args.query.as_deref().map(str::to_lowercase);
        let (states, entities, areas, devices) = tokio::try_join!(
            self.rest.get_json(&["states"], &[]),
            self.ws
                .request(json!({"type":"config/entity_registry/list"})),
            self.ws.request(json!({"type":"config/area_registry/list"})),
            self.ws
                .request(json!({"type":"config/device_registry/list"})),
        )?;
        let entities = indexed(&entities, "entity_id")?;
        let areas = indexed(&areas, "area_id")?;
        let devices = indexed(&devices, "id")?;
        let mut records: Vec<_> = states
            .as_array()
            .context("invalid state list")?
            .iter()
            .collect();
        records.sort_by_key(|record| record["entity_id"].as_str().unwrap_or_default());
        let mut markdown = String::from(
            "| entity_id | area | state | unit | key_attrs | last_changed |\n|---|---|---|---|---|---|\n",
        );
        let mut count = 0;
        for record in records {
            let id = field(record, "entity_id");
            let Ok(domain) = entity_domain(id) else {
                continue;
            };
            let attrs = &record["attributes"];
            let entity = entities.get(id).copied().unwrap_or(&Value::Null);
            let device = devices
                .get(field(entity, "device_id"))
                .copied()
                .unwrap_or(&Value::Null);
            let area = entity["area_id"]
                .as_str()
                .or_else(|| device["area_id"].as_str())
                .unwrap_or_default();
            let area_name = areas.get(area).map_or(area, |entry| field(entry, "name"));
            let state = field(record, "state");
            let class = attrs["device_class"]
                .as_str()
                .or_else(|| entity["device_class"].as_str())
                .unwrap_or_default();
            if !matches_filter(&args.domain, domain)
                || !matches_filter(&args.device_class, class)
                || !matches_filter(&args.state_filter, state)
                || (!matches_filter(&args.area, area) && !matches_filter(&args.area, area_name))
                || query.as_ref().is_some_and(|query| {
                    ![
                        id,
                        field(attrs, "friendly_name"),
                        field(entity, "name"),
                        field(entity, "original_name"),
                    ]
                    .iter()
                    .any(|value| value.to_lowercase().contains(query))
                })
            {
                continue;
            }
            let key_attrs = [
                "friendly_name",
                "device_class",
                "temperature",
                "battery_level",
                "brightness",
                "current_temperature",
            ]
            .iter()
            .filter_map(|key| {
                let value = attrs.get(key)?;
                if value.is_string() || value.is_number() || value.is_boolean() {
                    Some(format!(
                        "{key}={}",
                        value
                            .as_str()
                            .map_or_else(|| value.to_string(), str::to_owned)
                    ))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
            let cells = [
                id,
                area_name,
                state,
                field(attrs, "unit_of_measurement"),
                &key_attrs,
                field(record, "last_changed"),
            ];
            for (cell, cap) in cells.into_iter().zip([255, 80, 100, 32, 160, 40]) {
                markdown.push_str("| ");
                let cell = self.config.clean(cell);
                markdown.push_str(
                    &prefix(&cell, cap)
                        .replace(['\r', '\n'], " ")
                        .replace('|', "\\|"),
                );
                markdown.push(' ');
            }
            markdown.push_str("|\n");
            count += 1;
            if count == limit {
                break;
            }
        }
        Ok(json!({"markdown":markdown,"count":count}))
    }

    async fn history(&self, args: History) -> Result<Value> {
        ensure!(
            (1..=8).contains(&args.entity_ids.len()),
            "expected 1–8 entity_ids"
        );
        for entity in &args.entity_ids {
            entity_domain(entity)?;
        }
        let hours = bounded(args.hours_back, 24, 168)?;
        let start = (OffsetDateTime::now_utc() - Duration::hours(hours as i64)).format(&Rfc3339)?;
        let filter = args.entity_ids.join(",");
        let data = self
            .rest
            .get_json(
                &["history", "period", &start],
                &[
                    ("filter_entity_id", &filter),
                    ("minimal_response", ""),
                    ("no_attributes", ""),
                ],
            )
            .await?;
        let mut summaries = Vec::new();
        let rows = data.as_array().context("invalid history result")?;
        for entity in &args.entity_ids {
            let series = rows.iter().filter_map(Value::as_array).find(|row| {
                row.first()
                    .is_some_and(|record| record["entity_id"] == entity.as_str())
            });
            summaries.push(match series {
                Some(series) => summarize_history(&self.config, entity, series),
                None => json!({"entity_id":entity,"samples":0}),
            });
        }
        Ok(json!({"start":start,"entities":summaries}))
    }

    async fn diagnostics(&self, args: Diagnostics) -> Result<Value> {
        let lines = bounded(args.tail_lines, 100, 250)?;
        if let Some(id) = &args.automation_id {
            ensure!(
                !id.is_empty() && id.len() <= 255 && !id.chars().any(char::is_control),
                "invalid automation_id"
            );
            if id.starts_with("automation.") {
                entity_domain(id)?;
            }
        }
        let (log, trace) = tokio::join!(self.rest.error_log(), async {
            match args.automation_id.as_deref() {
                Some(id) => self.trace(id).await,
                None => Ok(Value::Null),
            }
        });
        let mut result = json!({"error_log":null,"trace":null});
        match log {
            Ok(log) => {
                let clean = self.config.clean(&log);
                let mut remaining = 12 * 1024;
                let mut tail = Vec::new();
                for line in clean.lines().rev().take(lines) {
                    if remaining <= 1 {
                        break;
                    }
                    let line = prefix(line, (remaining - 1).min(1024));
                    tail.push(line);
                    remaining -= line.len() + 1;
                }
                tail.reverse();
                result["error_log"] = json!(tail.join("\n"));
            }
            Err(error) if args.automation_id.is_none() || trace.is_err() => return Err(error),
            Err(error) => result["error_log_error"] = json!(self.config.clean(&error.to_string())),
        }
        match trace {
            Ok(trace) => result["trace"] = trace,
            Err(error) => result["trace_error"] = json!(self.config.clean(&error.to_string())),
        }
        Ok(result)
    }

    async fn trace(&self, id: &str) -> Result<Value> {
        let mut item = id.to_owned();
        if id.starts_with("automation.") {
            let state = self.rest.get_json(&["states", id], &[]).await?;
            item = state["attributes"]["id"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| state["attributes"]["id"].as_u64().map(|id| id.to_string()))
                .context("automation entity has no trace ID; use its configured automation ID")?;
        }
        let list = self
            .ws
            .request(json!({"type":"trace/list","domain":"automation","item_id":item}))
            .await?;
        let entries = list.as_array().context("invalid trace list")?;
        let run = entries
            .iter()
            .filter(|run| {
                run["run_id"].is_string()
                    && run["not_triggered"] != true
                    && run["state"] != "running"
            })
            .max_by_key(|run| {
                // HA returns separate running/error/complete buckets, not one sorted list.
                run["timestamp"]["start"]
                    .as_str()
                    .and_then(|s| OffsetDateTime::parse(s, &Rfc3339).ok())
            });
        let Some(run) = run else {
            return Ok(Value::Null);
        };
        let trace = self
            .ws
            .request(json!({
                "type":"trace/get","domain":"automation","item_id":item,"run_id":run["run_id"]
            }))
            .await?;
        let mut steps = VecDeque::new();
        let mut trigger = Value::Null;
        let mut failed_condition = Value::Null;
        let mut exception = trace["error"].clone();
        if let Some(paths) = trace["trace"].as_object() {
            for (path, entries) in paths {
                let Some(entries) = entries.as_array() else {
                    continue;
                };
                for entry in entries {
                    let result = &entry["result"];
                    let clean_path = self.config.clean(path);
                    let clean_path = prefix(&clean_path, 255);
                    if path.starts_with("trigger/") && trigger.is_null() {
                        trigger = compact_value(
                            &self.config,
                            &entry["changed_variables"]["trigger"],
                            3072,
                        );
                    }
                    if (path.starts_with("condition/") || path.contains("/condition/"))
                        && result["result"] == false
                    {
                        failed_condition = json!({"path":clean_path,"result":compact_value(&self.config,result,512)});
                    }
                    if entry["error"].is_string() {
                        exception = entry["error"].clone();
                    }
                    if steps.len() == 16 {
                        steps.pop_front();
                    }
                    steps.push_back(json!({
                        "path":clean_path,"result":compact_value(&self.config,result, 256),
                        "error":compact_value(&self.config,&entry["error"],256)
                    }));
                }
            }
        }
        Ok(json!({
            "item_id":prefix(&self.config.clean(&item),255),"run_id":compact_value(&self.config,&run["run_id"],255),
            "timestamp":compact_value(&self.config,&trace["timestamp"],256),
            "last_step":compact_value(&self.config,&trace["last_step"],255),
            "execution":compact_value(&self.config,&trace["script_execution"],128),
            "trigger":trigger,"failed_condition":failed_condition,
            "exception":compact_value(&self.config,&exception,1024),"steps":steps,
        }))
    }

    async fn call_service(&self, args: Service) -> Result<Value> {
        self.config
            .check_service(&args.domain, &args.service, &args.target_entities)?;
        let mut body = checked_data(args.service_data)?;
        if !args.target_entities.is_empty() {
            body.insert("entity_id".into(), json!(args.target_entities));
        }
        self.service_result(&args.domain, &args.service, &Value::Object(body), true)
            .await
    }

    async fn automation(&self, args: Automation) -> Result<Value> {
        ensure!(
            entity_domain(&args.entity_id)? == "automation",
            "expected an automation.* entity"
        );
        self.config.check_domain("automation")?;
        let (service, body) = match args.action {
            AutomationAction::Trigger => (
                "trigger",
                json!({"entity_id":args.entity_id,"skip_condition":false}),
            ),
            AutomationAction::Enable => ("turn_on", json!({"entity_id":args.entity_id})),
            AutomationAction::Disable => ("turn_off", json!({"entity_id":args.entity_id})),
            AutomationAction::ReloadAll => ("reload", json!({})),
        };
        self.service_result("automation", service, &body, false)
            .await
    }

    async fn notify(&self, args: Notification) -> Result<Value> {
        self.config.check_domain("notify")?;
        let target = args.target_service.as_deref().unwrap_or("notify");
        let (domain, service) = match target {
            "persistent_notification.create" | "persistent_notification" => {
                ("persistent_notification", "create")
            }
            value => ("notify", value.strip_prefix("notify.").unwrap_or(value)),
        };
        ensure!(
            slug(service) && service != "send_message",
            "expected a named notify service or persistent_notification.create"
        );
        ensure!(
            args.title.len() <= 512 && args.message.len() <= 4096,
            "notification text is too long"
        );
        ensure!(
            args.tag.as_ref().is_none_or(|tag| tag.len() <= 255),
            "notification tag is too long"
        );
        let actions = args.actions.unwrap_or_default();
        ensure!(
            actions.len() <= 8
                && actions.iter().all(|action| {
                    !action.action.is_empty()
                        && action.action.len() <= 255
                        && !action.title.is_empty()
                        && action.title.len() <= 255
                }),
            "invalid notification actions"
        );
        let mut body = json!({"title":args.title,"message":args.message});
        if domain == "persistent_notification" {
            ensure!(
                actions.is_empty(),
                "persistent notifications do not support actions"
            );
            if let Some(tag) = args.tag {
                body["notification_id"] = json!(tag);
            }
        } else {
            if let Some(tag) = args.tag {
                body["data"]["tag"] = json!(tag);
            }
            if !actions.is_empty() {
                body["data"]["actions"] = json!(actions);
            }
        }
        self.service_result(domain, service, &body, false).await
    }

    async fn service_result(
        &self,
        domain: &str,
        service: &str,
        body: &Value,
        discover: bool,
    ) -> Result<Value> {
        let mut result = self.rest.service(domain, service, body, discover).await?;
        if let Some(response) = result.get_mut("response") {
            *response = compact_value(&self.config, response, 8192);
        }
        Ok(result)
    }
}

fn indexed<'a>(value: &'a Value, key: &str) -> Result<HashMap<&'a str, &'a Value>> {
    Ok(value
        .as_array()
        .context("invalid Home Assistant registry listing")?
        .iter()
        .filter_map(|entry| Some((entry[key].as_str()?, entry)))
        .collect())
}

fn matches_filter(filter: &Option<String>, value: &str) -> bool {
    filter
        .as_ref()
        .is_none_or(|filter| filter.eq_ignore_ascii_case(value))
}

fn field<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}

fn summarize_history(config: &Config, entity: &str, series: &[Value]) -> Value {
    let mut previous = None;
    let mut timeline = VecDeque::new();
    let mut transitions = 0;
    let mut count = 0;
    let mut mean = 0.0;
    let mut min = f64::INFINITY;
    let mut max = f64::NEG_INFINITY;
    for entry in series {
        let Some(state) = entry["state"].as_str() else {
            continue;
        };
        if previous != Some(state) {
            if previous.is_some() {
                transitions += 1;
            }
            previous = Some(state);
            if timeline.len() == 48 {
                timeline.pop_front();
            }
            let ts = entry["last_changed"]
                .as_str()
                .or_else(|| entry["last_updated"].as_str())
                .unwrap_or_default();
            timeline.push_back(json!([prefix(ts, 40), prefix(&config.clean(state), 128)]));
        }
        if let Ok(number) = state.parse::<f64>()
            && number.is_finite()
        {
            count += 1;
            mean = mean * (1.0 - 1.0 / f64::from(count)) + number / f64::from(count);
            min = min.min(number);
            max = max.max(number);
        }
    }
    let current = previous.map(|state| {
        let numeric = state.parse::<f64>().ok().filter(|value| value.is_finite());
        numeric.map_or_else(
            || json!(prefix(&config.clean(state), 128)),
            |number| json!(number),
        )
    });
    let mut summary = json!({"entity_id":entity,"samples":series.len(),"current":current,"transitions_count":transitions});
    if count > 0 {
        summary["min"] = json!(min);
        summary["max"] = json!(max);
        summary["mean"] = json!(mean);
    } else {
        summary["timeline"] = json!(timeline);
        summary["timeline_truncated"] =
            json!(transitions + usize::from(previous.is_some()) > timeline.len());
    }
    summary
}

pub(crate) fn compact_value(config: &Config, value: &Value, cap: usize) -> Value {
    let text = config.clean(&value.to_string());
    if text.len() > cap {
        return json!({"preview":prefix(&text,cap),"truncated":true});
    }
    serde_json::from_str(&text).unwrap_or(Value::String(text))
}
