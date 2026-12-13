use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, Method, Response, Url, redirect::Policy};
use serde_json::{Value, json};

use crate::config::{Config, MAX_BODY, TIMEOUT};

pub(crate) struct RestClient {
    client: Client,
    base: Url,
    token: String,
}

impl RestClient {
    pub(crate) fn new(config: &Config) -> Result<Self> {
        let mut builder = Client::builder()
            .redirect(Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .timeout(TIMEOUT);
        if let Some(pem) = &config.ca {
            let roots =
                reqwest::Certificate::from_pem_bundle(pem).context("invalid HA_CA_CERT_PATH")?;
            ensure!(
                !roots.is_empty(),
                "HA_CA_CERT_PATH contains no certificates"
            );
            for root in roots {
                builder = builder.add_root_certificate(root);
            }
        }
        Ok(Self {
            client: builder.build()?,
            base: config.url.join("api/")?,
            token: config.token.clone(),
        })
    }

    async fn request(
        &self,
        method: Method,
        segments: &[&str],
        query: &[(&str, &str)],
        body: Option<&Value>,
    ) -> Result<Response> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("HTTP URL")
            .pop_if_empty()
            .extend(segments);
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        let mut request = self.client.request(method, url).bearer_auth(&self.token);
        if let Some(value) = body {
            request = request.json(value);
        }
        request.send().await.map_err(|err| {
            anyhow::anyhow!("Home Assistant REST request failed: {}", err.without_url())
        })
    }

    async fn body(response: Response, cap: usize, truncate: bool) -> Result<Vec<u8>> {
        let mut response = response;
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)?
        {
            let remaining = cap - bytes.len();
            if chunk.len() > remaining {
                ensure!(
                    truncate,
                    "Home Assistant REST response exceeded {cap} bytes"
                );
                bytes.extend_from_slice(&chunk[..remaining]);
                break;
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    fn successful(response: Response) -> Result<Response> {
        let status = response.status();
        ensure!(
            status.is_success(),
            "Home Assistant REST returned HTTP {status}"
        );
        Ok(response)
    }

    pub(crate) async fn get_json(
        &self,
        segments: &[&str],
        query: &[(&str, &str)],
    ) -> Result<Value> {
        let response = Self::successful(self.request(Method::GET, segments, query, None).await?)?;
        serde_json::from_slice(&Self::body(response, MAX_BODY, false).await?)
            .context("invalid Home Assistant REST JSON")
    }

    pub(crate) async fn error_log(&self) -> Result<String> {
        let response =
            Self::successful(self.request(Method::GET, &["error_log"], &[], None).await?)?;
        Ok(String::from_utf8_lossy(&Self::body(response, MAX_BODY, false).await?).into_owned())
    }

    pub(crate) async fn template(&self, config: &Config, template: &str) -> Result<String> {
        let response = self
            .request(
                Method::POST,
                &["template"],
                &[],
                Some(&json!({"template":template})),
            )
            .await?;
        let status = response.status();
        let cap = if status.is_success() { 8192 } else { 1024 };
        let bytes = Self::body(response, cap + self.token.len(), true).await?;
        let output = config.clean(&String::from_utf8_lossy(&bytes));
        let output = prefix(&output, cap);
        if !status.is_success() {
            bail!("Home Assistant template HTTP {status}: {output}");
        }
        Ok(output.to_owned())
    }

    pub(crate) async fn service(
        &self,
        domain: &str,
        service: &str,
        body: &Value,
        discover_response: bool,
    ) -> Result<Value> {
        let mut query = Vec::new();
        if discover_response {
            let descriptions = self.get_json(&["services"], &[]).await?;
            let service_info = descriptions
                .as_array()
                .context("invalid Home Assistant service registry")?
                .iter()
                .find(|entry| entry["domain"] == domain)
                .and_then(|entry| entry["services"].get(service))
                .context("service not registered in Home Assistant")?;
            // HA rejects return_response for services registered with SupportsResponse.NONE.
            if service_info["response"].is_object() {
                query.push(("return_response", ""));
            }
        }
        let response = Self::successful(
            self.request(
                Method::POST,
                &["services", domain, service],
                &query,
                Some(body),
            )
            .await?,
        )?;
        let bytes = Self::body(response, MAX_BODY, false).await?;
        if bytes.is_empty() {
            return Ok(json!({"ok": true}));
        }
        let result: Value =
            serde_json::from_slice(&bytes).context("invalid Home Assistant service result")?;
        let changed = result
            .as_array()
            .or_else(|| result["changed_states"].as_array());
        let changed_entities: Vec<_> = changed
            .into_iter()
            .flatten()
            .filter_map(|entry| entry["entity_id"].as_str())
            .filter(|entity| crate::config::entity_domain(entity).is_ok())
            .take(50)
            .collect();
        Ok(
            json!({"ok":true,"changed_entities":changed_entities,"response":result.get("service_response")}),
        )
    }
}

pub(crate) fn prefix(value: &str, max: usize) -> &str {
    &value[..value.floor_char_boundary(max.min(value.len()))]
}
