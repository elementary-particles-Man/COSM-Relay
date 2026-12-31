//! Human-editable JSON configuration for COSM-Relay (Rev.3.1 LAN-first policy).
//!
//! Defaults:
//! - profile: `lan`
//! - listen_addr: `0.0.0.0` (never defaults to loopback)
//! - listen_port / MCP standard port: `18100`
//! - MLA standard port: `18000`
//!
//! Plaintext credentials are forbidden in JSON (`deny_unknown_fields` + credential_file path only).
//! Invalid configuration or port conflict fails explicitly with no automatic downgrade or fallback.

use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::gate::IpCidr;

pub const DEFAULT_LISTEN_ADDR: &str = "0.0.0.0";
pub const DEFAULT_MCP_PORT: u16 = 18100;
pub const DEFAULT_MLA_PORT: u16 = 18000;
pub const DEFAULT_PROFILE: &str = "lan";
pub const DEFAULT_CONFIG_PATH: &str = "config/cosm-relay.json";
pub const DEFAULT_MLA_ROOT: &str = "/dev/shm/cosm-relay-mla";
pub const DEFAULT_MLA_CAPACITY: u64 = 67_108_864;
pub const DEFAULT_MAX_CONNS: usize = 256;
pub const DEFAULT_MAX_IN_FLIGHT_BYTES: usize = 67_108_864;
pub const DEFAULT_FORWARD_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_CLEAR_QUEUE_CAPACITY: usize = 1024;
pub const DEFAULT_MCP_SESSION_IDLE_TIMEOUT_SECS: u64 = 300;

fn default_mcp_session_idle_timeout_secs() -> u64 {
    DEFAULT_MCP_SESSION_IDLE_TIMEOUT_SECS
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpConfig {
    pub url: String,
    pub endpoint: String,
    #[serde(default = "default_mcp_session_idle_timeout_secs")]
    pub session_idle_timeout_secs: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MlaConfig {
    pub url: String,
    pub root: Option<String>,
    pub capacity_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClearConfig {
    pub socket: Option<String>,
    pub service_uid: Option<String>,
    /// File path reference only. Plaintext secrets are forbidden inside JSON.
    pub credential_file: Option<String>,
    #[serde(default = "default_clear_kind")]
    pub kind: String,
    #[serde(default = "default_clear_namespace")]
    pub namespace: String,
    #[serde(default = "default_clear_queue_capacity")]
    pub queue_capacity: usize,
}

fn default_clear_kind() -> String {
    "mcp".into()
}

fn default_clear_namespace() -> String {
    "relay-cp".into()
}

fn default_clear_queue_capacity() -> usize {
    DEFAULT_CLEAR_QUEUE_CAPACITY
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitsConfig {
    pub max_conns: usize,
    pub max_in_flight_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceRuleConfig {
    pub allowed_scopes: Vec<String>,
    /// Map of `principal -> credential_file_path` (no plaintext secrets in JSON).
    pub credential_files: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceDirectoryConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_dir_max_services")]
    pub max_services: usize,
    #[serde(default = "default_dir_ttl_secs")]
    pub default_ttl_secs: u64,
    #[serde(default = "default_dir_max_ttl_secs")]
    pub max_ttl_secs: u64,
    #[serde(default = "default_dir_max_changes")]
    pub max_changes: usize,
    #[serde(default = "default_dir_allowed_schemes")]
    pub allowed_schemes: Vec<String>,
    #[serde(default)]
    pub services: BTreeMap<String, ServiceRuleConfig>,
}

fn default_dir_max_services() -> usize {
    64
}
fn default_dir_ttl_secs() -> u64 {
    300
}
fn default_dir_max_ttl_secs() -> u64 {
    86_400
}
fn default_dir_max_changes() -> usize {
    256
}
fn default_dir_allowed_schemes() -> Vec<String> {
    vec!["https".into(), "http".into()]
}

impl Default for ServiceDirectoryConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_services: default_dir_max_services(),
            default_ttl_secs: default_dir_ttl_secs(),
            max_ttl_secs: default_dir_max_ttl_secs(),
            max_changes: default_dir_max_changes(),
            allowed_schemes: default_dir_allowed_schemes(),
            services: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelayConfig {
    pub profile: String,
    pub listen_addr: String,
    pub listen_port: u16,
    pub mcp: McpConfig,
    pub mla: MlaConfig,
    pub clear: ClearConfig,
    pub allow_cidrs: Vec<String>,
    #[serde(default)]
    pub static_routes: BTreeMap<String, String>,
    pub limits: LimitsConfig,
    pub forward_timeout_ms: u64,
    #[serde(default)]
    pub service_directory: ServiceDirectoryConfig,
}

impl RelayConfig {
    pub fn default_lan() -> Self {
        Self {
            profile: DEFAULT_PROFILE.into(),
            listen_addr: DEFAULT_LISTEN_ADDR.into(),
            listen_port: DEFAULT_MCP_PORT,
            mcp: McpConfig {
                url: format!("http://{}:{}", DEFAULT_LISTEN_ADDR, DEFAULT_MCP_PORT),
                endpoint: "/mcp".into(),
                session_idle_timeout_secs: DEFAULT_MCP_SESSION_IDLE_TIMEOUT_SECS,
            },
            mla: MlaConfig {
                url: format!("http://{}:{}", DEFAULT_LISTEN_ADDR, DEFAULT_MLA_PORT),
                root: Some(DEFAULT_MLA_ROOT.into()),
                capacity_bytes: DEFAULT_MLA_CAPACITY,
            },
            clear: ClearConfig {
                socket: None,
                service_uid: None,
                credential_file: None,
                kind: default_clear_kind(),
                namespace: default_clear_namespace(),
                queue_capacity: DEFAULT_CLEAR_QUEUE_CAPACITY,
            },
            allow_cidrs: vec![
                "127.0.0.0/8".into(),
                "10.0.0.0/8".into(),
                "172.16.0.0/12".into(),
                "192.168.0.0/16".into(),
                "::1/128".into(),
                "fc00::/7".into(),
                "fe80::/10".into(),
            ],
            static_routes: BTreeMap::new(),
            limits: LimitsConfig {
                max_conns: DEFAULT_MAX_CONNS,
                max_in_flight_bytes: DEFAULT_MAX_IN_FLIGHT_BYTES,
            },
            forward_timeout_ms: DEFAULT_FORWARD_TIMEOUT_MS,
            service_directory: ServiceDirectoryConfig::default(),
        }
    }

    pub fn load_from_path(path: &Path) -> Result<Self, String> {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read config '{}': {}", path.display(), e))?;
        let cfg: Self = serde_json::from_str(&raw)
            .map_err(|e| format!("invalid JSON config '{}': {}", path.display(), e))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.profile != "lan" {
            return Err(format!(
                "unsupported profile '{}' (only 'lan' is implemented; no automatic downgrade)",
                self.profile
            ));
        }
        let _ip: IpAddr = self
            .listen_addr
            .parse()
            .map_err(|e| format!("invalid listen_addr '{}': {}", self.listen_addr, e))?;
        if self.listen_port == 0 {
            return Err("invalid listen_port: 0 is not allowed".into());
        }
        if self.mcp.url.trim().is_empty() || !self.mcp.endpoint.starts_with('/') {
            return Err(
                "invalid mcp config: url must be non-empty and endpoint must start with '/'".into(),
            );
        }
        if self.mcp.session_idle_timeout_secs == 0 {
            return Err("invalid mcp.session_idle_timeout_secs: must be > 0".into());
        }
        if self.mla.url.trim().is_empty() {
            return Err("invalid mla config: url must be non-empty".into());
        }
        if self.mla.root.is_some() && self.mla.capacity_bytes == 0 {
            return Err("invalid mla config: capacity_bytes must be > 0 when root is set".into());
        }
        if self.allow_cidrs.is_empty() {
            return Err("invalid allow_cidrs: at least one CIDR is required".into());
        }
        for c in &self.allow_cidrs {
            IpCidr::parse(c).map_err(|e| format!("invalid allow_cidrs entry '{}': {}", c, e))?;
        }
        for (name, addr_s) in &self.static_routes {
            if name.trim().is_empty() {
                return Err("invalid static_routes: route name must be non-empty".into());
            }
            let _: SocketAddr = addr_s.parse().map_err(|e| {
                format!("invalid static_routes['{}'] address '{}': {}", name, addr_s, e)
            })?;
        }
        if self.limits.max_conns == 0 {
            return Err("invalid limits.max_conns: must be > 0".into());
        }
        if self.limits.max_in_flight_bytes == 0 {
            return Err("invalid limits.max_in_flight_bytes: must be > 0".into());
        }
        if self.forward_timeout_ms == 0 {
            return Err("invalid forward_timeout_ms: must be > 0".into());
        }
        let clear_fields = [
            self.clear.socket.is_some(),
            self.clear.service_uid.is_some(),
            self.clear.credential_file.is_some(),
        ];
        let set_count = clear_fields.iter().filter(|&&x| x).count();
        if set_count != 0 && set_count != 3 {
            return Err(
                "invalid clear config: socket, service_uid, and credential_file must all be set or all be null"
                    .into(),
            );
        }
        if self.clear.queue_capacity == 0 {
            return Err("invalid clear.queue_capacity: must be > 0".into());
        }
        if self.service_directory.max_services == 0 {
            return Err("invalid service_directory.max_services: must be > 0".into());
        }
        if self.service_directory.default_ttl_secs == 0
            || self.service_directory.max_ttl_secs == 0
            || self.service_directory.default_ttl_secs > self.service_directory.max_ttl_secs
        {
            return Err("invalid service_directory TTL bounds".into());
        }
        if self.service_directory.allowed_schemes.is_empty() {
            return Err("invalid service_directory.allowed_schemes: must be non-empty".into());
        }
        for (svc_id, rule) in &self.service_directory.services {
            if svc_id.trim().is_empty() {
                return Err("invalid service_directory.services key: must be non-empty".into());
            }
            if rule.allowed_scopes.is_empty() {
                return Err(format!(
                    "invalid service_directory.services['{}'].allowed_scopes: must be non-empty",
                    svc_id
                ));
            }
            for sc in &rule.allowed_scopes {
                if sc != "lan_direct" && sc != "public_https" {
                    return Err(format!(
                        "invalid scope '{}' in service_directory.services['{}']",
                        sc, svc_id
                    ));
                }
            }
            for (principal, path_s) in &rule.credential_files {
                if principal.trim().is_empty() || path_s.trim().is_empty() {
                    return Err(format!(
                        "invalid credential_files entry in service_directory.services['{}']",
                        svc_id
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn listen_socket_addr(&self) -> Result<SocketAddr, String> {
        let ip: IpAddr = self
            .listen_addr
            .parse()
            .map_err(|e| format!("invalid listen_addr '{}': {}", self.listen_addr, e))?;
        Ok(SocketAddr::new(ip, self.listen_port))
    }

    pub fn parsed_allow_cidrs(&self) -> Result<Vec<IpCidr>, String> {
        self.allow_cidrs
            .iter()
            .map(|c| IpCidr::parse(c).map_err(|e| format!("invalid CIDR '{}': {}", c, e)))
            .collect()
    }

    pub fn parsed_static_routes(&self) -> Result<BTreeMap<String, SocketAddr>, String> {
        let mut out = BTreeMap::new();
        for (name, addr_s) in &self.static_routes {
            let addr: SocketAddr = addr_s.parse().map_err(|e| {
                format!("invalid static_routes['{}'] address '{}': {}", name, addr_s, e)
            })?;
            out.insert(name.clone(), addr);
        }
        Ok(out)
    }
}
