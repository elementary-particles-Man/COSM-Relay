//! P2: Gate (LAN profile — trusted LAN, no WAN exposure by default).
//!
//! Distinguishes self-declared identifiers from verified identifiers.
//! Reserves an explicit extension boundary for future WAN zero-trust adapters.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GateProfile {
    Lan,
}

/// Strictly distinguishes self-declared vs verified entity identifiers.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum SubjectIdentity {
    SelfDeclared(String),
    Verified(String),
}

impl SubjectIdentity {
    pub fn as_str(&self) -> &str {
        match self {
            SubjectIdentity::SelfDeclared(s) | SubjectIdentity::Verified(s) => s,
        }
    }

    pub fn is_verified(&self) -> bool {
        matches!(self, SubjectIdentity::Verified(_))
    }
}

/// Simple CIDR block parser/matcher (no external crate dependency).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IpCidr {
    addr: IpAddr,
    prefix: u8,
}

impl IpCidr {
    pub fn parse(s: &str) -> Result<Self, String> {
        let (ip_s, pref_s) = s
            .split_once('/')
            .ok_or_else(|| format!("invalid CIDR (missing /): {}", s))?;
        let addr: IpAddr = ip_s
            .trim()
            .parse()
            .map_err(|_| format!("invalid IP in CIDR: {}", s))?;
        let prefix: u8 = pref_s
            .trim()
            .parse()
            .map_err(|_| format!("invalid prefix in CIDR: {}", s))?;
        let max = match addr {
            IpAddr::V4(_) => 32,
            IpAddr::V6(_) => 128,
        };
        if prefix > max {
            return Err(format!("prefix out of range in CIDR: {}", s));
        }
        Ok(Self { addr, prefix })
    }

    pub fn contains(&self, ip: IpAddr) -> bool {
        match (self.addr, ip) {
            (IpAddr::V4(net), IpAddr::V4(target)) => {
                if self.prefix == 0 {
                    return true;
                }
                let mask = u32::MAX << (32 - self.prefix);
                (u32::from(net) & mask) == (u32::from(target) & mask)
            }
            (IpAddr::V6(net), IpAddr::V6(target)) => {
                if self.prefix == 0 {
                    return true;
                }
                let mask = u128::MAX << (128 - self.prefix);
                (u128::from(net) & mask) == (u128::from(target) & mask)
            }
            _ => false,
        }
    }
}

/// Extension boundary for future WAN zero-trust verification.
/// Not implemented in the LAN profile.
pub trait WanZeroTrustBoundary: Send + Sync {
    fn verify_peer(&self, peer_ip: IpAddr, presented_token: Option<&[u8]>) -> Result<SubjectIdentity, String>;
}

pub struct LanGate {
    pub profile: GateProfile,
    allowed_cidrs: Vec<IpCidr>,
}

impl LanGate {
    /// Default trusted-LAN allowlist: loopback + RFC1918 private networks + IPv6 loopback.
    /// Never exposes WAN addresses by default.
    pub fn default_lan() -> Self {
        let allowed_cidrs = vec![
            IpCidr::parse("127.0.0.0/8").unwrap(),
            IpCidr::parse("10.0.0.0/8").unwrap(),
            IpCidr::parse("172.16.0.0/12").unwrap(),
            IpCidr::parse("192.168.0.0/16").unwrap(),
            IpCidr::parse("::1/128").unwrap(),
        ];
        Self {
            profile: GateProfile::Lan,
            allowed_cidrs,
        }
    }

    pub fn with_allowed_cidrs(cidrs: Vec<IpCidr>) -> Self {
        Self {
            profile: GateProfile::Lan,
            allowed_cidrs: cidrs,
        }
    }

    pub fn allow_peer(&self, ip: IpAddr) -> bool {
        self.allowed_cidrs.iter().any(|c| c.contains(ip))
    }

    pub fn is_loopback(ip: IpAddr) -> bool {
        match ip {
            IpAddr::V4(v4) => v4.is_loopback() || v4 == Ipv4Addr::UNSPECIFIED,
            IpAddr::V6(v6) => v6.is_loopback() || v6 == Ipv6Addr::UNSPECIFIED,
        }
    }

    pub fn allowed_cidrs(&self) -> &[IpCidr] {
        &self.allowed_cidrs
    }
}
