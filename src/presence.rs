//! P2: Volatile presence registry and nickname resolution.
//!
//! - Tracks active subjects and sessions in volatile memory only (no permanent roster).
//! - Distinguishes `subject_count` from `connection_count`.
//! - Releases disconnected sessions and empty subjects immediately.
//! - Nickname priority:
//!     1. Self-preferred nickname (highest)
//!     2. Operator display label (fallback when self-preferred is unset)
//!     3. Provisional identifier fallback (`subject_id`)
//! - On duplicate nicknames across distinct subjects: notifies affected subjects
//!   without forced rename, first-come reservation, or connection rejection.
//! - Nicknames are NEVER used as authentication or routing keys.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::gate::SubjectIdentity;

pub const DUPLICATE_NICKNAME_NOTICE: &str =
    "同じ呼称の接続主体がいます。紛らわしい場合は呼称を調整してください。";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresenceNotification {
    pub target_subject_id: String,
    pub nickname: String,
    pub message: String,
}

#[derive(Clone, Debug)]
struct SessionEntry {
    subject_id: String,
    verified: bool,
    self_nickname: Option<String>,
    operator_label: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PresenceSnapshot {
    pub subject_count: usize,
    pub verified_subject_count: usize,
    pub connection_count: usize,
}

/// Public roster entry returned by roll-call (`relay/roster` and `relay/register`).
/// TCP-routed and MCP-pull subjects are presented uniformly via `deliverable: true`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresenceMemberView {
    pub subject_id: String,
    pub nickname: String,
    pub verified: bool,
    pub deliverable: bool,
}

pub struct PresenceRegistry {
    sessions: BTreeMap<String, SessionEntry>,
}

impl Default for PresenceRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl PresenceRegistry {
    pub fn new() -> Self {
        Self {
            sessions: BTreeMap::new(),
        }
    }

    pub fn snapshot(&self) -> PresenceSnapshot {
        let subjects: BTreeSet<&str> = self
            .sessions
            .values()
            .map(|s| s.subject_id.as_str())
            .collect();
        // Do not equate unverified self-declared IDs with verified distinct subjects.
        let verified_subjects: BTreeSet<&str> = self
            .sessions
            .values()
            .filter(|s| s.verified)
            .map(|s| s.subject_id.as_str())
            .collect();
        PresenceSnapshot {
            subject_count: subjects.len(),
            verified_subject_count: verified_subjects.len(),
            connection_count: self.sessions.len(),
        }
    }

    /// Escape control characters so display labels cannot inject terminal/UI sequences.
    pub fn sanitize_display(input: &str) -> String {
        let mut out = String::with_capacity(input.len());
        for ch in input.chars() {
            if ch.is_control() {
                out.extend(ch.escape_default());
            } else {
                out.push(ch);
            }
        }
        out
    }

    /// Resolve effective display nickname following the strict priority order.
    fn resolve_nickname(entry: &SessionEntry) -> String {
        if let Some(ref nick) = entry.self_nickname {
            if !nick.trim().is_empty() {
                return Self::sanitize_display(nick);
            }
        }
        if let Some(ref op) = entry.operator_label {
            if !op.trim().is_empty() {
                return Self::sanitize_display(op);
            }
        }
        Self::sanitize_display(&entry.subject_id)
    }

    /// Register or update a session connection.
    /// Returns duplicate-nickname notices for ALL affected distinct subjects.
    /// Never rejects duplicate nicknames, never forces a rename.
    pub fn connect(
        &mut self,
        session_id: impl Into<String>,
        identity: &SubjectIdentity,
        self_nickname: Option<String>,
        operator_label: Option<String>,
    ) -> Vec<PresenceNotification> {
        let sid = session_id.into();
        let subject_id = identity.as_str().to_string();
        let entry = SessionEntry {
            subject_id,
            verified: identity.is_verified(),
            self_nickname,
            operator_label,
        };
        let eff_nick = Self::resolve_nickname(&entry);
        self.sessions.insert(sid, entry);
        self.duplicate_notices_for(&eff_nick)
    }

    /// Update a session's nickname (self-preferred always overrides operator label).
    pub fn update_nickname(
        &mut self,
        session_id: &str,
        self_nickname: Option<String>,
        operator_label: Option<String>,
    ) -> Vec<PresenceNotification> {
        let Some(entry) = self.sessions.get_mut(session_id) else {
            return Vec::new();
        };
        if self_nickname.is_some() {
            entry.self_nickname = self_nickname;
        }
        if operator_label.is_some() {
            entry.operator_label = operator_label;
        }
        let eff_nick = Self::resolve_nickname(entry);
        self.duplicate_notices_for(&eff_nick)
    }

    pub fn effective_nickname(&self, session_id: &str) -> Option<String> {
        self.sessions.get(session_id).map(Self::resolve_nickname)
    }

    pub fn is_verified(&self, session_id: &str) -> bool {
        self.sessions
            .get(session_id)
            .is_some_and(|s| s.verified)
    }

    pub fn subject_id_of(&self, session_id: &str) -> Option<String> {
        self.sessions.get(session_id).map(|s| s.subject_id.clone())
    }

    pub fn has_subject(&self, subject_id: &str) -> bool {
        self.sessions.values().any(|s| s.subject_id == subject_id)
    }

    /// Build a deduplicated roster view of all currently connected subjects.
    pub fn list_members<F>(&self, is_deliverable: F) -> Vec<PresenceMemberView>
    where
        F: Fn(&str) -> bool,
    {
        let mut by_subject: BTreeMap<String, PresenceMemberView> = BTreeMap::new();
        for s in self.sessions.values() {
            let nick = Self::resolve_nickname(s);
            let entry = by_subject
                .entry(s.subject_id.clone())
                .or_insert_with(|| PresenceMemberView {
                    subject_id: Self::sanitize_display(&s.subject_id),
                    nickname: nick.clone(),
                    verified: s.verified,
                    deliverable: is_deliverable(&s.subject_id),
                });
            if s.verified {
                entry.verified = true;
            }
            if is_deliverable(&s.subject_id) {
                entry.deliverable = true;
            }
        }
        by_subject.into_values().collect()
    }

    /// Generate lifecycle notifications (`joined` / `left` / `expired`) to all other subjects.
    pub fn lifecycle_notices(
        &self,
        actor_subject_id: &str,
        actor_nickname: &str,
        event: &str,
    ) -> Vec<PresenceNotification> {
        let label = match event {
            "joined" => "入室",
            "left" => "退室",
            "expired" => "失効",
            _ => event,
        };
        let msg = format!(
            "{}: {} ({})",
            label,
            Self::sanitize_display(actor_nickname),
            Self::sanitize_display(actor_subject_id)
        );
        let recipients: BTreeSet<String> = self
            .sessions
            .values()
            .map(|s| s.subject_id.clone())
            .filter(|id| id != actor_subject_id)
            .collect();
        recipients
            .into_iter()
            .map(|target_subject_id| PresenceNotification {
                target_subject_id,
                nickname: Self::sanitize_display(actor_nickname),
                message: msg.clone(),
            })
            .collect()
    }

    /// Disconnect and immediately release the session state.
    pub fn disconnect(&mut self, session_id: &str) -> bool {
        self.sessions.remove(session_id).is_some()
    }

    fn duplicate_notices_for(&self, nickname: &str) -> Vec<PresenceNotification> {
        let mut affected: BTreeSet<String> = BTreeSet::new();
        for s in self.sessions.values() {
            if Self::resolve_nickname(s) == nickname {
                affected.insert(s.subject_id.clone());
            }
        }
        if affected.len() <= 1 {
            return Vec::new();
        }
        affected
            .into_iter()
            .map(|target_subject_id| PresenceNotification {
                target_subject_id,
                nickname: nickname.to_string(),
                message: DUPLICATE_NICKNAME_NOTICE.to_string(),
            })
            .collect()
    }
}
