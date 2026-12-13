use std::{collections::HashSet, env, path::Path, time::Duration};

use anyhow::{Context, Result, anyhow, ensure};
use globset::{Glob, GlobSet, GlobSetBuilder};
use reqwest::Url;
use serde_json::{Map, Value};

pub(crate) const TIMEOUT: Duration = Duration::from_secs(15);
pub(crate) const MAX_BODY: usize = 8 * 1024 * 1024;
const DEFAULT_DOMAINS: &str = "light,switch,climate,fan,media_player,scene,script,automation,notify,input_boolean,input_select,input_number,vacuum";
const SENSITIVE: &[&str] = &["lock", "alarm_control_panel", "cover", "valve", "siren"];
const DENIED: &str = "PERMISSION_DENIED_SENSITIVE_DOMAIN";

pub struct Config {
    pub(crate) url: Url,
    pub(crate) token: String,
    pub(crate) ca: Option<Vec<u8>>,
    domains: HashSet<String>,
    sensitive: GlobSet,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let optional = |name: &str| match env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(env::VarError::NotPresent) => Ok(None),
            Err(_) => Err(anyhow!("{name} must be UTF-8")),
        };
        Self::new(
            &optional("HA_URL")?.context("HA_URL is required")?,
            optional("HA_TOKEN")?.context("HA_TOKEN is required")?,
            optional("HA_ALLOW_DOMAINS")?.as_deref(),
            optional("HA_ALLOW_SENSITIVE_ENTITIES")?.as_deref(),
            optional("HA_CA_CERT_PATH")?.as_deref().map(Path::new),
        )
    }

    pub fn new(
        url: &str,
        token: String,
        domains: Option<&str>,
        sensitive: Option<&str>,
        ca_path: Option<&Path>,
    ) -> Result<Self> {
        let mut url = Url::parse(url).context("invalid HA_URL")?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none(),
            "HA_URL must be an HTTP(S) base URL without credentials, query or fragment"
        );
        ensure!(
            !token.is_empty()
                && token.len() <= 8192
                && token.bytes().all(|byte| byte.is_ascii_graphic()),
            "HA_TOKEN must be a nonempty bearer token without whitespace"
        );
        if !url.path().ends_with('/') {
            url.path_segments_mut()
                .map_err(|_| anyhow!("invalid HA_URL path"))?
                .push("");
        }
        let mut allow = HashSet::new();
        for domain in entries(domains.unwrap_or(DEFAULT_DOMAINS)) {
            ensure!(slug(domain), "invalid HA_ALLOW_DOMAINS entry");
            allow.insert(domain.to_owned());
        }
        let mut globs = GlobSetBuilder::new();
        for pattern in entries(sensitive.unwrap_or_default()) {
            globs.add(Glob::new(pattern).context("invalid HA_ALLOW_SENSITIVE_ENTITIES glob")?);
        }
        Ok(Self {
            url,
            token,
            ca: ca_path
                .map(std::fs::read)
                .transpose()
                .context("read HA_CA_CERT_PATH")?,
            domains: allow,
            sensitive: globs.build()?,
        })
    }

    pub(crate) fn check_service(
        &self,
        domain: &str,
        service: &str,
        targets: &[String],
    ) -> Result<()> {
        ensure!(slug(domain) && slug(service), "invalid domain or service");
        let qualified = format!("{domain}.{service}");
        if matches!(
            qualified.as_str(),
            "homeassistant.stop" | "hassio.host_shutdown"
        ) {
            ensure!(
                targets.is_empty() && self.sensitive_allowed(domain, &qualified),
                "{DENIED}: {qualified}"
            );
            return Ok(());
        }
        if SENSITIVE.contains(&domain) {
            ensure!(
                !targets.is_empty(),
                "{DENIED}: explicit {domain} entities required"
            );
        }
        ensure!(
            targets.len() <= 50,
            "at most 50 target_entities are allowed"
        );
        for target in targets {
            let target_domain = entity_domain(target)?;
            if SENSITIVE.contains(&target_domain) {
                ensure!(
                    self.sensitive_allowed(target_domain, target),
                    "{DENIED}: {target}"
                );
            }
            ensure!(
                (target_domain == domain || domain == "homeassistant") && target_domain != "group",
                "explicit target_entities must belong to the service domain (groups are unsupported)"
            );
            ensure!(
                domain != "homeassistant"
                    || self.domains.contains(target_domain)
                    || SENSITIVE.contains(&target_domain),
                "PERMISSION_DENIED_DOMAIN: {target_domain}"
            );
        }
        ensure!(
            self.domains.contains(domain) || SENSITIVE.contains(&domain),
            "PERMISSION_DENIED_DOMAIN: {domain}"
        );
        ensure!(!targets.is_empty(), "explicit target_entities are required");
        // These core services can otherwise ignore the explicit entity selector or
        // run caller-defined actions. Named scripts use script.turn_on instead.
        let permitted = match domain {
            "homeassistant" => matches!(service, "turn_on" | "turn_off" | "toggle"),
            "hassio" => false,
            "scene" => service == "turn_on",
            "automation" => matches!(service, "trigger" | "turn_on" | "turn_off" | "toggle"),
            "script" => matches!(service, "turn_on" | "turn_off" | "toggle"),
            _ => true,
        };
        ensure!(permitted, "PERMISSION_DENIED_SERVICE: {qualified}");
        Ok(())
    }

    fn sensitive_allowed(&self, domain: &str, target: &str) -> bool {
        self.sensitive.is_match(domain) || self.sensitive.is_match(target)
    }

    pub(crate) fn check_domain(&self, domain: &str) -> Result<()> {
        ensure!(
            self.domains.contains(domain),
            "PERMISSION_DENIED_DOMAIN: {domain}"
        );
        Ok(())
    }

    pub(crate) fn clean(&self, text: &str) -> String {
        feno_plugin_sdk::redact_secrets(&text.replace(&self.token, "[REDACTED]"))
    }
}

fn entries(list: &str) -> impl Iterator<Item = &str> {
    list.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
}

pub(crate) fn slug(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 255
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

pub(crate) fn entity_domain(entity: &str) -> Result<&str> {
    let (domain, id) = entity
        .split_once('.')
        .context("expected a concrete Home Assistant entity ID")?;
    ensure!(
        entity.len() <= 255 && slug(domain) && slug(id),
        "expected a concrete Home Assistant entity ID"
    );
    Ok(domain)
}

pub(crate) fn checked_data(value: Option<Map<String, Value>>) -> Result<Map<String, Value>> {
    let map = value.unwrap_or_default();
    ensure!(
        serde_json::to_vec(&map)?.len() <= 16 * 1024,
        "service_data exceeds 16 KiB"
    );
    check_fields(&map)?;
    Ok(map)
}

fn check_fields(map: &Map<String, Value>) -> Result<()> {
    for (key, value) in map {
        // Also reject plural, nested and differently cased selectors. The only
        // entity_id sent on the wire is assembled from validated target_entities.
        check_selector_value(key)?;
        let key = key.to_ascii_lowercase();
        let key = key.trim().replace('-', "_");
        ensure!(
            ![
                "target",
                "targets",
                "entity",
                "entities",
                "device",
                "devices",
                "area",
                "areas",
                "floor",
                "floors",
                "label",
                "labels",
                "group",
                "service",
                "action",
                "actions",
                "sequence",
                "variables",
                "exclude",
            ]
            .contains(&key.split('_').next().unwrap_or_default())
                && key != "data_template",
            "PERMISSION_DENIED_TARGET: service_data contains a selector or executable field"
        );
        check_value(value)?;
    }
    Ok(())
}

fn check_value(value: &Value) -> Result<()> {
    match value {
        Value::Object(map) => check_fields(map),
        Value::Array(items) => items.iter().try_for_each(check_value),
        Value::String(text) => check_selector_value(text),
        _ => Ok(()),
    }
}

fn check_selector_value(text: &str) -> Result<()> {
    let contains_sensitive_id = text
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.'))
        .any(|word| {
            let word = word.trim_matches('.');
            word.split_once('.').is_some_and(|(domain, _)| {
                SENSITIVE
                    .iter()
                    .any(|name| domain.eq_ignore_ascii_case(name))
            })
        });
    ensure!(
        !contains_sensitive_id,
        "PERMISSION_DENIED_TARGET: use target_entities for sensitive entity IDs"
    );
    Ok(())
}
