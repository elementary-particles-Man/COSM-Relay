//! Volatile, bounded Service Directory for COSM-Relay (BRG-ECO-RELAY-REQ-001 / IMPLEMENT-005).
//!
//! Design boundaries:
//! - Independent logical module called from the MCP HTTP endpoint (`/mcp`).
//! - Does NOT modify or reuse `relay_register`, TCP delivery, Presence, MLA tmpfs, or CLEAR.
//! - Completely volatile and bounded: no persistent DB, no CLEAR checkpoint storage.
//! - On Relay restart, old locations are NOT treated as valid; authorized principals must re-register.
//! - `Registered` is NEVER treated as `Reachable`; `reachability` is always `"unverified"`.
//! - Service management credentials are loaded from separate files at startup, never logged,
//!   never returned, never stored in JSON, and redacted in `Debug`.

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use url::Url;

use crate::config::ServiceDirectoryConfig;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointScope {
    LanDirect,
    PublicHttps,
}

impl EndpointScope {
    pub fn parse(s: &str) -> Result<Self, &'static str> {
        match s {
            "lan_direct" => Ok(Self::LanDirect),
            "public_https" => Ok(Self::PublicHttps),
            _ => Err("invalid_scope"),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::LanDirect => "lan_direct",
            Self::PublicHttps => "public_https",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServiceStatus {
    Unregistered,
    Registered,
    Expired,
    Revoked,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceRecord {
    pub service_id: String,
    pub scope: EndpointScope,
    pub url: String,
    pub transport: String,
    pub owner_principal: String,
    pub boot_generation: u64,
    pub source_generation: u64,
    pub relay_generation: u64,
    pub updated_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
    pub status: ServiceStatus,
    /// Explicitly distinguishes registration from reachability.
    pub reachability: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance_label: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChangeEntry {
    pub relay_generation: u64,
    pub service_id: String,
    pub scope: EndpointScope,
    pub action: String,
    pub boot_generation: u64,
    pub source_generation: u64,
    pub updated_at_unix_ms: u64,
    pub status: ServiceStatus,
}

/// Credential bytes wrapper that never prints secrets in Debug.
struct SecretBytes(Vec<u8>);

impl std::fmt::Debug for SecretBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "<REDACTED>")
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

struct ServiceRule {
    allowed_scopes: Vec<EndpointScope>,
    credentials: BTreeMap<String, SecretBytes>,
}

struct DirectoryInner {
    records: BTreeMap<(String, EndpointScope), ServiceRecord>,
    changes: VecDeque<ChangeEntry>,
    relay_gen: u64,
}

pub struct ServiceDirectory {
    relay_instance_id: String,
    enabled: bool,
    max_services: usize,
    default_ttl_secs: u64,
    max_ttl_secs: u64,
    max_changes: usize,
    allowed_schemes: Vec<String>,
    rules: BTreeMap<String, ServiceRule>,
    inner: Mutex<DirectoryInner>,
}

fn generate_relay_instance_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("relay-{}-{:x}", std::process::id(), nanos)
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn validate_service_url(
    raw_url: &str,
    scope: EndpointScope,
    allowed_schemes: &[String],
) -> Result<(), &'static str> {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() || trimmed.len() > 2048 || trimmed.chars().any(|c| c.is_control()) {
        return Err("invalid_url");
    }
    let parsed = Url::parse(trimmed).map_err(|_| "invalid_url")?;
    let scheme = parsed.scheme();
    if !allowed_schemes.iter().any(|s| s.eq_ignore_ascii_case(scheme)) {
        return Err("url_scheme_not_allowed");
    }
    if scope == EndpointScope::PublicHttps && scheme != "https" {
        return Err("public_scope_requires_https");
    }
    if scheme != "http" && scheme != "https" {
        return Err("url_scheme_not_allowed");
    }
    if !parsed.has_host() || parsed.host_str().is_none_or(|h| h.is_empty()) {
        return Err("invalid_url_host");
    }
    // Reject embedded userinfo (e.g. https://user:pass@host)
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("url_userinfo_forbidden");
    }
    // Initial contract forbids query strings and fragments entirely.
    // Also reject raw trailing '?' or '#' which produce empty Some("").
    if parsed.query().is_some() || trimmed.contains('?') {
        return Err("url_query_forbidden");
    }
    if parsed.fragment().is_some() || trimmed.contains('#') {
        return Err("url_fragment_forbidden");
    }
    Ok(())
}

impl ServiceDirectory {
    pub fn from_config(cfg: &ServiceDirectoryConfig) -> Result<Self, String> {
        let mut rules = BTreeMap::new();
        for (svc_id, rule_cfg) in &cfg.services {
            let mut scopes = Vec::new();
            for s in &rule_cfg.allowed_scopes {
                let sc = EndpointScope::parse(s).map_err(|_| {
                    format!(
                        "invalid allowed_scopes entry '{}' for service '{}'",
                        s, svc_id
                    )
                })?;
                scopes.push(sc);
            }
            let mut creds = BTreeMap::new();
            for (principal, path_s) in &rule_cfg.credential_files {
                let raw = fs::read_to_string(Path::new(path_s)).map_err(|e| {
                    format!(
                        "failed to read credential_file '{}' for service '{}' principal '{}': {}",
                        path_s, svc_id, principal, e
                    )
                })?;
                let trimmed = raw.trim_end_matches(&['\r', '\n'][..]);
                if trimmed.is_empty() {
                    return Err(format!(
                        "empty credential_file for service '{}' principal '{}'",
                        svc_id, principal
                    ));
                }
                creds.insert(principal.clone(), SecretBytes(trimmed.as_bytes().to_vec()));
            }
            rules.insert(
                svc_id.clone(),
                ServiceRule {
                    allowed_scopes: scopes,
                    credentials: creds,
                },
            );
        }
        Ok(Self {
            relay_instance_id: generate_relay_instance_id(),
            enabled: cfg.enabled,
            max_services: cfg.max_services,
            default_ttl_secs: cfg.default_ttl_secs,
            max_ttl_secs: cfg.max_ttl_secs,
            max_changes: cfg.max_changes,
            allowed_schemes: cfg.allowed_schemes.clone(),
            rules,
            inner: Mutex::new(DirectoryInner {
                records: BTreeMap::new(),
                changes: VecDeque::new(),
                relay_gen: 0,
            }),
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub fn relay_instance_id(&self) -> &str {
        &self.relay_instance_id
    }

    fn verify_write_auth(
        &self,
        service_id: &str,
        principal: &str,
        credential: &str,
        scope: EndpointScope,
    ) -> Result<(), &'static str> {
        let Some(rule) = self.rules.get(service_id) else {
            return Err("service_not_configured");
        };
        if !rule.allowed_scopes.contains(&scope) {
            return Err("scope_not_allowed");
        }
        let Some(expected) = rule.credentials.get(principal) else {
            return Err("unauthorized_principal");
        };
        if !constant_time_eq(expected.0.as_slice(), credential.as_bytes()) {
            return Err("invalid_credential");
        }
        Ok(())
    }

    pub fn register_or_update(&self, params: &Value, is_update: bool) -> Value {
        if !self.enabled {
            return json!({"ok": false, "error": "service_directory_disabled"});
        }
        let Some(expected_inst) = params
            .get("expected_relay_instance_id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        else {
            return json!({
                "ok": false,
                "error": "missing_expected_relay_instance_id",
                "relay_instance_id": self.relay_instance_id
            });
        };
        if expected_inst != self.relay_instance_id {
            return json!({
                "ok": false,
                "error": "relay_instance_mismatch",
                "relay_instance_id": self.relay_instance_id
            });
        }
        let service_id = params
            .get("service_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        let url = params.get("url").and_then(|v| v.as_str()).unwrap_or("").trim();
        let transport = params
            .get("transport")
            .and_then(|v| v.as_str())
            .unwrap_or("streamable_http")
            .trim();
        let scope_s = params
            .get("scope")
            .and_then(|v| v.as_str())
            .unwrap_or("lan_direct");
        let principal = params
            .get("principal")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let credential = params
            .get("credential")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let boot_gen = params
            .get("boot_generation")
            .and_then(|v| v.as_u64())
            .unwrap_or(1);
        let source_gen = params
            .get("source_generation")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let ttl_secs = params
            .get("ttl_secs")
            .and_then(|v| v.as_u64())
            .unwrap_or(self.default_ttl_secs)
            .clamp(1, self.max_ttl_secs);
        let fingerprint = params
            .get("fingerprint")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let instance_label = params
            .get("instance_label")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());

        if service_id.is_empty() || service_id.len() > 128 {
            return json!({"ok": false, "error": "invalid_service_id"});
        }
        if source_gen == 0 {
            return json!({"ok": false, "error": "invalid_source_generation"});
        }
        let Ok(scope) = EndpointScope::parse(scope_s) else {
            return json!({"ok": false, "error": "invalid_scope"});
        };
        if let Err(e) = self.verify_write_auth(service_id, principal, credential, scope) {
            return json!({"ok": false, "error": e});
        }
        if let Err(e) = validate_service_url(url, scope, &self.allowed_schemes) {
            return json!({"ok": false, "error": e});
        }
        if transport.is_empty() || transport.len() > 64 {
            return json!({"ok": false, "error": "invalid_transport"});
        }

        let now = now_unix_ms();
        let expires_at = now.saturating_add(ttl_secs.saturating_mul(1000));
        let key = (service_id.to_string(), scope);

        let Ok(mut inner) = self.inner.lock() else {
            return json!({"ok": false, "error": "directory_lock_failed"});
        };

        if let Some(existing) = inner.records.get(&key) {
            let new_ver = (boot_gen, source_gen);
            let old_ver = (existing.boot_generation, existing.source_generation);
            if new_ver < old_ver {
                return json!({
                    "ok": false,
                    "error": "stale_generation",
                    "current_boot_generation": existing.boot_generation,
                    "current_source_generation": existing.source_generation,
                    "current_relay_generation": existing.relay_generation
                });
            }
            if new_ver == old_ver {
                let same_content = existing.url == url
                    && existing.transport == transport
                    && existing.owner_principal == principal
                    && existing.fingerprint == fingerprint
                    && existing.instance_label == instance_label;
                if same_content {
                    // Idempotent resend MUST NOT extend TTL.
                    return json!({
                        "ok": true,
                        "relay_instance_id": self.relay_instance_id,
                        "idempotent": true,
                        "record": existing
                    });
                }
                return json!({
                    "ok": false,
                    "error": "generation_conflict",
                    "current_boot_generation": existing.boot_generation,
                    "current_source_generation": existing.source_generation,
                    "current_relay_generation": existing.relay_generation
                });
            }
        } else {
            if is_update {
                return json!({"ok": false, "error": "service_not_registered"});
            }
            if inner.records.len() >= self.max_services {
                return json!({"ok": false, "error": "directory_full"});
            }
        }

        inner.relay_gen = inner.relay_gen.saturating_add(1);
        let relay_gen = inner.relay_gen;
        let record = ServiceRecord {
            service_id: service_id.to_string(),
            scope,
            url: url.to_string(),
            transport: transport.to_string(),
            owner_principal: principal.to_string(),
            boot_generation: boot_gen,
            source_generation: source_gen,
            relay_generation: relay_gen,
            updated_at_unix_ms: now,
            expires_at_unix_ms: expires_at,
            status: ServiceStatus::Registered,
            reachability: "unverified",
            fingerprint,
            instance_label,
        };
        inner.records.insert(key, record.clone());
        let action = if is_update { "update" } else { "register" };
        if self.max_changes > 0 {
            if inner.changes.len() >= self.max_changes {
                inner.changes.pop_front();
            }
            inner.changes.push_back(ChangeEntry {
                relay_generation: relay_gen,
                service_id: service_id.to_string(),
                scope,
                action: action.to_string(),
                boot_generation: boot_gen,
                source_generation: source_gen,
                updated_at_unix_ms: now,
                status: ServiceStatus::Registered,
            });
        }

        json!({
            "ok": true,
            "relay_instance_id": self.relay_instance_id,
            "idempotent": false,
            "record": record
        })
    }

    pub fn resolve(&self, params: &Value) -> Value {
        if !self.enabled {
            return json!({"ok": false, "error": "service_directory_disabled"});
        }
        let service_id = params
            .get("service_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        if service_id.is_empty() {
            return json!({"ok": false, "error": "invalid_service_id"});
        }
        let scope_filter = params
            .get("scope")
            .and_then(|v| v.as_str())
            .and_then(|s| EndpointScope::parse(s).ok());
        if params.get("scope").is_some() && scope_filter.is_none() {
            return json!({"ok": false, "error": "invalid_scope"});
        }

        let now = now_unix_ms();
        let Ok(inner) = self.inner.lock() else {
            return json!({"ok": false, "error": "directory_lock_failed"});
        };

        let mut matches = Vec::new();
        for ((sid, sc), rec) in &inner.records {
            if sid != service_id {
                continue;
            }
            if let Some(f) = scope_filter {
                if *sc != f {
                    continue;
                }
            }
            let mut view = rec.clone();
            if view.status == ServiceStatus::Registered && now >= view.expires_at_unix_ms {
                view.status = ServiceStatus::Expired;
            }
            matches.push(view);
        }

        if matches.is_empty() {
            return json!({
                "ok": true,
                "relay_instance_id": self.relay_instance_id,
                "service_id": service_id,
                "status": ServiceStatus::Unregistered,
                "reachability": "unverified",
                "endpoints": []
            });
        }
        let primary_status = if matches.iter().any(|r| r.status == ServiceStatus::Registered) {
            ServiceStatus::Registered
        } else {
            ServiceStatus::Expired
        };
        json!({
            "ok": true,
            "relay_instance_id": self.relay_instance_id,
            "service_id": service_id,
            "status": primary_status,
            "reachability": "unverified",
            "endpoints": matches
        })
    }

    pub fn list(&self) -> Value {
        if !self.enabled {
            return json!({"ok": false, "error": "service_directory_disabled"});
        }
        let now = now_unix_ms();
        let Ok(inner) = self.inner.lock() else {
            return json!({"ok": false, "error": "directory_lock_failed"});
        };
        let mut items = Vec::with_capacity(inner.records.len());
        for rec in inner.records.values() {
            let mut view = rec.clone();
            if view.status == ServiceStatus::Registered && now >= view.expires_at_unix_ms {
                view.status = ServiceStatus::Expired;
            }
            items.push(view);
        }
        json!({
            "ok": true,
            "relay_instance_id": self.relay_instance_id,
            "relay_generation": inner.relay_gen,
            "services": items
        })
    }

    pub fn changes(&self, params: &Value) -> Value {
        if !self.enabled {
            return json!({"ok": false, "error": "service_directory_disabled"});
        }
        let Some(req_instance) = params
            .get("relay_instance_id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        else {
            return json!({
                "ok": false,
                "error": "missing_or_invalid_relay_instance_id",
                "relay_instance_id": self.relay_instance_id
            });
        };
        let Some(since_gen) = params.get("since_generation").and_then(|v| v.as_u64()) else {
            return json!({
                "ok": false,
                "error": "missing_or_invalid_since_generation",
                "relay_instance_id": self.relay_instance_id
            });
        };
        let Ok(inner) = self.inner.lock() else {
            return json!({"ok": false, "error": "directory_lock_failed"});
        };
        let oldest_available_base_generation = inner
            .changes
            .front()
            .map(|c| c.relay_generation.saturating_sub(1))
            .unwrap_or(inner.relay_gen);

        if req_instance != self.relay_instance_id {
            return json!({
                "ok": true,
                "relay_instance_id": self.relay_instance_id,
                "since_generation": since_gen,
                "current_relay_generation": inner.relay_gen,
                "oldest_available_base_generation": oldest_available_base_generation,
                "full_resync_required": true,
                "resync_reason": "instance_mismatch",
                "changes": []
            });
        }
        if since_gen > inner.relay_gen {
            return json!({
                "ok": true,
                "relay_instance_id": self.relay_instance_id,
                "since_generation": since_gen,
                "current_relay_generation": inner.relay_gen,
                "oldest_available_base_generation": oldest_available_base_generation,
                "full_resync_required": true,
                "resync_reason": "future_generation",
                "changes": []
            });
        }
        if since_gen < oldest_available_base_generation {
            return json!({
                "ok": true,
                "relay_instance_id": self.relay_instance_id,
                "since_generation": since_gen,
                "current_relay_generation": inner.relay_gen,
                "oldest_available_base_generation": oldest_available_base_generation,
                "full_resync_required": true,
                "resync_reason": "generation_evicted",
                "changes": []
            });
        }

        let entries: Vec<ChangeEntry> = inner
            .changes
            .iter()
            .filter(|c| c.relay_generation > since_gen)
            .cloned()
            .collect();
        json!({
            "ok": true,
            "relay_instance_id": self.relay_instance_id,
            "since_generation": since_gen,
            "current_relay_generation": inner.relay_gen,
            "oldest_available_base_generation": oldest_available_base_generation,
            "full_resync_required": false,
            "resync_reason": Value::Null,
            "changes": entries
        })
    }
}
