use std::{
    collections::{HashMap, VecDeque},
    future::pending,
    io::Read,
    sync::{Arc, LazyLock, Mutex},
};

use feno_plugin_sdk::events::{
    CursorCodec, EventDescriptor, EventOccurrence, EventStreamSink, EventsPollPage,
    McpEventDeliveryMode, Sep3415Error, Sep3415EventSource, now_ms,
};
use globset::{Glob, GlobMatcher};
use regex::Regex;
use serde::Deserialize;
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::{
    sync::watch,
    time::{Duration, Instant},
};

use crate::{
    Config, HomeAssistant,
    config::{TIMEOUT, entity_domain},
    rest_client::prefix,
};

pub(crate) const UPSTREAM_EVENTS: [&str; 3] = [
    "state_changed",
    "system_log_event",
    "repairs_issue_registry_updated",
];
const MAX_FILTERS: usize = 64;
const MAX_PENDING: usize = 256;
const REPLAY: usize = 256;
const IDLE: Duration = Duration::from_secs(30 * 60);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    State,
    Failure,
    Repair,
}

impl Kind {
    const ALL: [Self; 3] = [Self::State, Self::Failure, Self::Repair];

    fn name(self) -> &'static str {
        match self {
            Self::State => "state.matched",
            Self::Failure => "automation.failed",
            Self::Repair => "repairs.issue_created",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Connecting,
    Ready,
    Rejected,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StateArgs {
    entity_glob: String,
    to_state: Option<String>,
    above: Option<f64>,
    below: Option<f64>,
    for_seconds: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FailureArgs {
    entity_glob: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RepairArgs {
    severity_min: Option<String>,
}

enum Filter {
    State { glob: GlobMatcher, args: StateArgs },
    Failure(GlobMatcher),
    Repair(Option<u8>),
}

impl Filter {
    fn parse(kind: Kind, args: &Value) -> Result<Self, Sep3415Error> {
        let invalid = || Sep3415Error::invalid_params("invalid event arguments");
        let glob = |pattern: &str| {
            if pattern.is_empty() || pattern.len() > 255 {
                return Err(invalid());
            }
            Ok(Glob::new(pattern).map_err(|_| invalid())?.compile_matcher())
        };
        match kind {
            Kind::State => {
                let args: StateArgs =
                    serde_json::from_value(args.clone()).map_err(|_| invalid())?;
                if args.for_seconds.is_some_and(|seconds| seconds > 86_400)
                    || args
                        .to_state
                        .as_ref()
                        .is_some_and(|state| state.len() > 255)
                    || matches!((args.above, args.below), (Some(low), Some(high)) if low >= high)
                {
                    return Err(invalid());
                }
                Ok(Self::State {
                    glob: glob(&args.entity_glob)?,
                    args,
                })
            }
            Kind::Failure => {
                let args: FailureArgs =
                    serde_json::from_value(args.clone()).map_err(|_| invalid())?;
                Ok(Self::Failure(glob(
                    args.entity_glob.as_deref().unwrap_or("*"),
                )?))
            }
            Kind::Repair => {
                let args: RepairArgs =
                    serde_json::from_value(args.clone()).map_err(|_| invalid())?;
                Ok(Self::Repair(
                    args.severity_min
                        .map(|s| severity(&s).ok_or_else(invalid))
                        .transpose()?,
                ))
            }
        }
    }
}

fn severity(value: &str) -> Option<u8> {
    match value.to_ascii_lowercase().as_str() {
        "warning" => Some(1),
        "error" => Some(2),
        "critical" => Some(3),
        _ => None,
    }
}

impl StateArgs {
    fn matches(&self, state: Option<&str>) -> bool {
        let Some(state) = state else { return false };
        let numeric = state.parse::<f64>().ok().filter(|value| value.is_finite());
        self.to_state.as_deref().is_none_or(|value| state == value)
            && self
                .above
                .is_none_or(|value| numeric.is_some_and(|n| n > value))
            && self
                .below
                .is_none_or(|value| numeric.is_some_and(|n| n < value))
    }
}

struct Held {
    deadline: Instant,
    data: Value,
}

struct Entry {
    seq: u64,
    at: u64,
    data: Option<Value>,
}

struct Session {
    kind: Kind,
    filter: Filter,
    generation: u64,
    seq: u64,
    ring: VecDeque<Entry>,
    holds: HashMap<String, Held>,
    used_at: Instant,
    streams: usize,
}

impl Session {
    fn append(&mut self, at: u64, data: Option<Value>) {
        self.seq += 1;
        if self.ring.len() == REPLAY {
            self.ring.pop_front();
        }
        self.ring.push_back(Entry {
            seq: self.seq,
            at,
            data,
        });
    }

    fn flush(&mut self, now: Instant, at: u64) -> bool {
        let mut matured: Vec<_> = self
            .holds
            .iter()
            .filter(|(_, hold)| hold.deadline <= now)
            .map(|(entity, hold)| (hold.deadline, entity.clone()))
            .collect();
        matured.sort_unstable();
        for (_, entity) in &matured {
            if let Some(hold) = self.holds.remove(entity) {
                self.append(at, Some(hold.data));
            }
        }
        !matured.is_empty()
    }

    fn state(&mut self, config: &Config, event: &Value, now: Instant, at: u64) -> bool {
        let Filter::State { glob, args } = &self.filter else {
            return false;
        };
        let Some(entity) = event["entity_id"].as_str() else {
            return false;
        };
        if entity_domain(entity).is_err() || !glob.is_match(entity) {
            return false;
        }
        let old = event["old_state"]["state"].as_str();
        let new = event["new_state"]["state"].as_str();
        if !args.matches(new) {
            self.holds.remove(entity);
            return false;
        }
        if old == new {
            return false;
        }
        let clean_state =
            |state: Option<&str>| state.map(|state| prefix(&config.clean(state), 255).to_owned());
        let data = || {
            json!({
                "entity_id":entity,
                "from_state":clean_state(old),
                "to_state":clean_state(new),
            })
        };
        let delay = args.for_seconds.unwrap_or(0);
        if delay == 0 {
            self.append(at, Some(data()));
            return true;
        }
        let stable_state = args.to_state.is_none() && args.above.is_none() && args.below.is_none();
        if stable_state || !args.matches(old) {
            if self.holds.len() == MAX_PENDING && !self.holds.contains_key(entity) {
                self.append(at, None);
                return true;
            }
            self.holds.insert(
                entity.to_owned(),
                Held {
                    deadline: now + Duration::from_secs(delay),
                    data: data(),
                },
            );
        } else if let Some(hold) = self.holds.get_mut(entity) {
            hold.data["to_state"] = json!(clean_state(new));
        }
        false
    }
}

struct State {
    status: [Status; 3],
    filters: HashMap<String, Session>,
    generation: u64,
}

pub(crate) struct EventHub {
    config: Arc<Config>,
    codec: CursorCodec,
    state: Mutex<State>,
    changed: watch::Sender<u64>,
}

struct Subscription<'a> {
    hub: &'a EventHub,
    key: String,
    codec: CursorCodec,
    generation: u64,
    cursor: String,
    pinned: bool,
}

impl Drop for Subscription<'_> {
    fn drop(&mut self) {
        if self.pinned
            && let Some(session) = self.hub.state.lock().unwrap().filters.get_mut(&self.key)
        {
            session.streams -= 1;
        }
    }
}

impl EventHub {
    pub(crate) fn new(config: Arc<Config>) -> anyhow::Result<Self> {
        let mut key = [0; 32];
        std::fs::File::open("/dev/urandom")?.read_exact(&mut key)?;
        Ok(Self {
            config,
            codec: CursorCodec::new(key)?,
            state: Mutex::new(State {
                status: [Status::Connecting; 3],
                filters: HashMap::new(),
                generation: 0,
            }),
            changed: watch::channel(0).0,
        })
    }

    fn signal(&self) {
        self.changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }

    pub(crate) fn has_filters(&self, kind: Kind) -> bool {
        self.state
            .lock()
            .unwrap()
            .filters
            .values()
            .any(|session| session.kind == kind)
    }

    pub(crate) fn subscription_result(&self, kind: Kind, success: bool) {
        self.state.lock().unwrap().status[kind as usize] = if success {
            Status::Ready
        } else {
            Status::Rejected
        };
        self.signal();
    }

    pub(crate) fn disconnected(&self) {
        let mut state = self.state.lock().unwrap();
        let was_ready = state.status;
        state.status.fill(Status::Connecting);
        for session in state.filters.values_mut() {
            if was_ready[session.kind as usize] == Status::Ready {
                session.holds.clear();
                session.append(now_ms(), None);
            }
        }
        drop(state);
        self.signal();
    }

    pub(crate) fn flush_holds(&self) {
        let mut state = self.state.lock().unwrap();
        let mut changed = false;
        for session in state.filters.values_mut() {
            changed |= session.flush(Instant::now(), now_ms());
        }
        drop(state);
        if changed {
            self.signal();
        }
    }

    pub(crate) async fn wait_for_hold_deadline(&self) {
        let deadline = self
            .state
            .lock()
            .unwrap()
            .filters
            .values()
            .flat_map(|session| session.holds.values().map(|hold| hold.deadline))
            .min();
        match deadline {
            Some(deadline) => tokio::time::sleep_until(deadline).await,
            None => pending().await,
        }
    }

    pub(crate) fn ingest(&self, kind: Kind, event: &Value) {
        let now = Instant::now();
        let at = now_ms();
        let failure = (kind == Kind::Failure)
            .then(|| failure_data(&self.config, event))
            .flatten();
        let repair = (kind == Kind::Repair)
            .then(|| repair_data(&self.config, event))
            .flatten();
        let mut state = self.state.lock().unwrap();
        let mut changed = false;
        for session in state
            .filters
            .values_mut()
            .filter(|session| session.kind == kind)
        {
            match &session.filter {
                Filter::State { .. } => {
                    changed |= session.flush(now, at);
                    changed |= session.state(&self.config, event, now, at);
                }
                Filter::Failure(glob) => {
                    if let Some(data) = &failure
                        && data["entity_id"]
                            .as_str()
                            .is_some_and(|id| glob.is_match(id))
                    {
                        session.append(at, Some(data.clone()));
                        changed = true;
                    }
                }
                Filter::Repair(min) => {
                    if let Some(data) = &repair {
                        let level = data["severity"].as_str().and_then(severity);
                        if min.is_none_or(|min| level.is_some_and(|level| level >= min)) {
                            session.append(at, Some(data.clone()));
                            changed = true;
                        }
                    }
                }
            }
        }
        drop(state);
        if changed {
            self.signal();
        }
    }

    async fn subscribe(
        &self,
        name: &str,
        args: &Value,
        cursor: Option<&str>,
        pinned: bool,
    ) -> Result<Subscription<'_>, Sep3415Error> {
        let kind = Kind::ALL
            .into_iter()
            .find(|kind| kind.name() == name)
            .ok_or_else(|| Sep3415Error::invalid_params("unknown event"))?;
        if !args.is_object() || args.to_string().len() > 4096 {
            return Err(Sep3415Error::invalid_params("invalid event arguments"));
        }
        let filter = Filter::parse(kind, args)?;
        let key = format!("{name}:{args}");
        let codec = self.codec.scoped(&key);
        let previous = cursor.map(|value| position(&codec, value)).transpose()?;
        if previous.is_none() {
            let mut changes = self.changed.subscribe();
            tokio::time::timeout(TIMEOUT, async {
                loop {
                    let status = self.state.lock().unwrap().status[kind as usize];
                    match status {
                        Status::Ready => return Ok(()),
                        Status::Rejected => {
                            return Err(Sep3415Error::upstream(
                                "Home Assistant rejected the event subscription",
                            ));
                        }
                        Status::Connecting => {
                            changes.changed().await.map_err(|_| Sep3415Error::Closed)?
                        }
                    }
                }
            })
            .await
            .map_err(|_| {
                Sep3415Error::upstream("Home Assistant event subscription is unavailable")
            })??;
        }
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        if !state.filters.contains_key(&key) && previous.is_none() {
            state.filters.retain(|_, session| {
                session.streams > 0 || now.duration_since(session.used_at) < IDLE
            });
            if state.filters.len() == MAX_FILTERS {
                return Err(Sep3415Error::upstream(
                    "Home Assistant event filter capacity reached",
                ));
            }
            state.generation += 1;
            let generation = state.generation;
            state.filters.insert(
                key.clone(),
                Session {
                    kind,
                    filter,
                    generation,
                    seq: 0,
                    ring: VecDeque::new(),
                    holds: HashMap::new(),
                    used_at: now,
                    streams: 0,
                },
            );
        }
        let session = state
            .filters
            .get_mut(&key)
            .ok_or(Sep3415Error::InvalidCursor)?;
        if let Some((generation, seq)) = previous
            && (session.generation != generation || seq > session.seq)
        {
            return Err(Sep3415Error::InvalidCursor);
        }
        let cursor = match cursor {
            Some(cursor) => cursor.to_owned(),
            None => encode(&codec, now_ms(), session.generation, session.seq)?,
        };
        session.used_at = now;
        session.streams += usize::from(pinned);
        Ok(Subscription {
            hub: self,
            key,
            codec,
            generation: session.generation,
            cursor,
            pinned,
        })
    }
}

fn encode(codec: &CursorCodec, at: u64, generation: u64, seq: u64) -> Result<String, Sep3415Error> {
    codec.encode(at, &format!("{generation}:{seq}"))
}

fn position(codec: &CursorCodec, cursor: &str) -> Result<(u64, u64), Sep3415Error> {
    let decoded = codec.decode(cursor)?;
    let (generation, seq) = decoded
        .last_id
        .split_once(':')
        .ok_or(Sep3415Error::InvalidCursor)?;
    let generation = generation
        .parse()
        .map_err(|_| Sep3415Error::InvalidCursor)?;
    let seq = seq.parse().map_err(|_| Sep3415Error::InvalidCursor)?;
    Ok((generation, seq))
}

impl Subscription<'_> {
    fn page(
        &self,
        cursor: &str,
        max_age_ms: Option<u64>,
        limit: usize,
    ) -> Result<EventsPollPage, Sep3415Error> {
        let (_, previous) = position(&self.codec, cursor)?;
        let mut state = self.hub.state.lock().unwrap();
        let session = state
            .filters
            .get_mut(&self.key)
            .filter(|session| session.generation == self.generation)
            .ok_or(Sep3415Error::InvalidCursor)?;
        session.used_at = Instant::now();
        let mut page = EventsPollPage {
            cursor: Some(cursor.to_owned()),
            next_poll_ms: Some(1_000),
            truncated: session
                .ring
                .front()
                .is_some_and(|entry| entry.seq > previous + 1),
            ..Default::default()
        };
        let cutoff = max_age_ms.map(|age| now_ms().saturating_sub(age));
        for entry in session.ring.iter().filter(|entry| entry.seq > previous) {
            // Stop before a gap after delivered events. Its truncation belongs
            // to the following page, not to occurrences before the gap.
            if page.events.len() == limit || (entry.data.is_none() && !page.events.is_empty()) {
                page.has_more = true;
                break;
            }
            let cursor = encode(&self.codec, entry.at, self.generation, entry.seq)?;
            page.cursor = Some(cursor.clone());
            match &entry.data {
                None => page.truncated = true,
                Some(data) if cutoff.is_none_or(|cutoff| entry.at >= cutoff) => {
                    let timestamp =
                        OffsetDateTime::from_unix_timestamp_nanos(i128::from(entry.at) * 1_000_000)
                            .unwrap_or(OffsetDateTime::UNIX_EPOCH)
                            .format(&Rfc3339)
                            .expect("UTC timestamp");
                    page.events.push(EventOccurrence {
                        event_id: format!(
                            "homeassistant:{}:{}:{}",
                            session.kind.name(),
                            self.generation,
                            entry.seq
                        ),
                        name: session.kind.name().into(),
                        timestamp,
                        data: data.clone(),
                        cursor: Some(cursor),
                    });
                }
                Some(_) => {}
            }
        }
        Ok(page)
    }
}

fn failure_data(config: &Config, event: &Value) -> Option<Value> {
    static ENTITY: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\b(?:automation|script)\.[a-z0-9_]+\b").unwrap());
    let level = event["level"].as_str()?;
    if severity(level)? < 2 {
        return None;
    }
    let logger = event["name"].as_str().unwrap_or_default();
    let messages = || {
        event["message"].as_str().into_iter().chain(
            event["message"]
                .as_array()
                .into_iter()
                .flatten()
                .rev()
                .filter_map(Value::as_str),
        )
    };
    let is_entity = |entity: &&str| matches!(entity_domain(entity), Ok("automation" | "script"));
    let entity = event["entity_id"].as_str().filter(is_entity).or_else(|| {
        logger
            .strip_prefix("homeassistant.components.")
            .filter(is_entity)
    });
    let (entity, message) = if let Some(entity) = entity {
        (entity, messages().next().unwrap_or_default())
    } else {
        // A shared HA logger does not encode the entity in its name.
        match logger {
            "homeassistant.components.automation"
            | "homeassistant.components.script"
            | "homeassistant.helpers.script" => messages().find_map(|message| {
                let entity = ENTITY.find(message)?.as_str();
                is_entity(&entity).then_some((entity, message))
            })?,
            _ => return None,
        }
    };
    Some(json!({
        "entity_id": entity, "level":level.to_ascii_uppercase(),
        "message":prefix(&config.clean(message),512),
        "exception":prefix(&config.clean(event["exception"].as_str().unwrap_or_default()),512)
    }))
}

fn repair_data(config: &Config, event: &Value) -> Option<Value> {
    if event["action"] != "create" {
        return None;
    }
    Some(json!({
        "domain":prefix(&config.clean(event["domain"].as_str()?),128),
        "issue_id":prefix(&config.clean(event["issue_id"].as_str()?),255),
        "severity":event["severity"].as_str().filter(|value| severity(value).is_some())
    }))
}

fn descriptor(
    kind: Kind,
    description: &str,
    properties: Value,
    required: &[&str],
) -> EventDescriptor {
    EventDescriptor {
        name: kind.name().into(),
        description: description.into(),
        input_schema: json!({"type":"object","properties":properties,"required":required,"additionalProperties":false}),
        delivery: vec![McpEventDeliveryMode::Push, McpEventDeliveryMode::Poll],
    }
}

#[feno_plugin_sdk::async_trait]
impl Sep3415EventSource for HomeAssistant {
    fn descriptors(&self) -> Vec<EventDescriptor> {
        vec![
            descriptor(
                Kind::State,
                "Matching entity state changes.",
                json!({
                    "entity_glob":{"type":"string"},"to_state":{"type":"string"},"above":{"type":"number"},
                    "below":{"type":"number"},"for_seconds":{"type":"integer","minimum":0,"maximum":86400}
                }),
                &["entity_glob"],
            ),
            descriptor(
                Kind::Failure,
                "Automation or script errors; requires Home Assistant system_log.fire_event.",
                json!({"entity_glob":{"type":"string"}}),
                &[],
            ),
            descriptor(
                Kind::Repair,
                "New Home Assistant repairs.",
                json!({
                    "severity_min":{"type":"string","enum":["warning","error","critical"]}
                }),
                &[],
            ),
        ]
    }

    async fn poll_events(
        &self,
        name: &str,
        args: &Value,
        cursor: Option<&str>,
        max_age_ms: Option<u64>,
        limit: usize,
    ) -> Result<EventsPollPage, Sep3415Error> {
        if limit == 0 {
            return Err(Sep3415Error::invalid_params("limit must be positive"));
        }
        let sub = self.events.subscribe(name, args, cursor, false).await?;
        match cursor {
            Some(cursor) => sub.page(cursor, max_age_ms, limit.min(50)),
            None => Ok(EventsPollPage::bootstrap(sub.cursor.clone())),
        }
    }

    async fn stream_events(
        &self,
        name: &str,
        args: &Value,
        cursor: Option<&str>,
        max_age_ms: Option<u64>,
        sink: EventStreamSink,
    ) -> Result<(), Sep3415Error> {
        let mut changed = self.events.changed.subscribe();
        let sub = self.events.subscribe(name, args, cursor, true).await?;
        let mut cursor = sub.cursor.clone();
        sink.active(&cursor).await?;
        let mut truncated = false;
        loop {
            changed.borrow_and_update();
            loop {
                let page = sub.page(&cursor, max_age_ms, 50)?;
                truncated |= page.truncated;
                for occurrence in page.events {
                    sink.emit(occurrence, truncated).await?;
                    truncated = false;
                }
                if let Some(next) = page.cursor
                    && next != cursor
                {
                    // Retain the last advertised cursor until a client has
                    // received the gap flag with an occurrence. Resuming
                    // before then must replay the gap.
                    if !truncated {
                        sink.active(&next).await?;
                    }
                    cursor = next;
                }
                if !page.has_more {
                    break;
                }
            }
            tokio::select! {
                _ = sink.closed() => return Ok(()),
                result = changed.changed() => result.map_err(|_| Sep3415Error::Closed)?,
            }
        }
    }
}
