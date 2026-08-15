//! Agents working as a team.
//!
//! Several workers in one process are only *parallel* until they can address
//! each other. This module is what makes them a team: a roster they can read,
//! mailboxes they can write to, and a delegation path that moves a task from
//! one worker's queue to another's.
//!
//! Three design decisions shape everything here.
//!
//! **Addressing is by role as well as by name.** A leader that has to know
//! `researcher-3` exists is coupled to the replica count; one that addresses
//! `role:researcher` is not. Roles are how a team survives being scaled.
//!
//! **Mailboxes are bounded and drop the oldest message.** An agent that stops
//! reading its mail must not be able to exhaust the process -- and when a
//! mailbox does overflow, the *newest* message is the one worth keeping, since
//! stale coordination chatter has usually been overtaken by events. Drops are
//! counted and reported rather than hidden.
//!
//! **Delegation is asynchronous, and results come back as mail.** A leader that
//! blocked waiting for a member's answer could be waiting on a member that is
//! blocked waiting for the leader; with a fleet of agents that deadlock is not
//! hypothetical. So `team_delegate` returns a ticket immediately and the result
//! is delivered to the requester's inbox when it is ready.

pub mod tools;

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tracing::{debug, warn};

use crate::config::TeamConfig;
use crate::error::{MinionError, Result};
use crate::id::InstanceId;

/// One agent's entry in the roster.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Member {
    /// Instance id: globally unique, used for logs and provenance.
    pub id: InstanceId,
    /// Routing name, unique within the team.
    pub name: String,
    /// Team role, e.g. `leader`, `researcher`. Several members may share one.
    pub role: String,
    /// What this member is for, in one line. Teammates read this to choose a
    /// recipient rather than having recipients hard-coded into prompts.
    #[serde(default)]
    pub description: String,
    /// Advertised capabilities.
    #[serde(default)]
    pub skills: Vec<String>,
}

/// Who a message is for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Recipient {
    /// One member, by routing name.
    Member(String),
    /// Everyone holding a role.
    Role(String),
    /// The whole team except the sender.
    Everyone,
}

impl Recipient {
    /// Parse the address form the model writes: `"alice"`, `"role:reviewer"`,
    /// or `"all"`.
    pub fn parse(raw: &str) -> Self {
        let raw = raw.trim();
        if let Some(role) = raw.strip_prefix("role:") {
            return Self::Role(role.trim().to_string());
        }
        if raw.eq_ignore_ascii_case("all") || raw.eq_ignore_ascii_case("everyone") {
            return Self::Everyone;
        }
        Self::Member(raw.to_string())
    }
}

impl std::fmt::Display for Recipient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Member(name) => write!(f, "{name}"),
            Self::Role(role) => write!(f, "role:{role}"),
            Self::Everyone => write!(f, "all"),
        }
    }
}

/// What kind of message this is, so a reader can prioritise without parsing
/// prose.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageKind {
    /// Informational.
    Note,
    /// Asks the recipient to do or answer something.
    Request,
    /// Answers an earlier request.
    Reply,
    /// Reports the outcome of a delegated task.
    TaskResult,
}

/// A message between agents.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeamMessage {
    pub id: String,
    pub from: String,
    pub from_role: String,
    pub to: Recipient,
    pub subject: String,
    pub body: String,
    pub kind: MessageKind,
    /// Milliseconds since the epoch.
    pub sent_at_ms: u64,
}

impl TeamMessage {
    pub fn new(
        from: &Member,
        to: Recipient,
        kind: MessageKind,
        subject: impl Into<String>,
        body: impl Into<String>,
    ) -> Self {
        Self {
            id: InstanceId::generate("msg").as_str().to_string(),
            from: from.name.clone(),
            from_role: from.role.clone(),
            to,
            subject: subject.into(),
            body: body.into(),
            kind,
            sent_at_ms: now_ms(),
        }
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// A task handed to a member by a teammate.
#[derive(Debug, Clone)]
pub struct DelegatedTask {
    /// Routing name of the member that asked.
    pub from: String,
    pub prompt: String,
    /// Ticket, echoed on the result message so the requester can correlate.
    pub ticket: String,
}

/// Somewhere a delegated task can be queued.
///
/// A trait rather than a channel so the team layer stays independent of how a
/// worker schedules its work -- and so tests can assert delegation without
/// starting one.
#[async_trait]
pub trait TaskSink: Send + Sync {
    async fn submit(&self, task: DelegatedTask) -> Result<()>;
}

/// A member's mailbox.
struct Mailbox {
    member: Member,
    messages: VecDeque<TeamMessage>,
    /// Messages discarded because the mailbox was full.
    dropped: u64,
    tasks: Option<Arc<dyn TaskSink>>,
    /// Wakes a worker that is waiting for mail.
    signal: Arc<Notify>,
}

/// The team: roster, mailboxes, and delegation.
pub struct Team {
    name: String,
    capacity: usize,
    max_message_bytes: usize,
    delegate_roles: Vec<String>,
    mailboxes: RwLock<BTreeMap<String, Mailbox>>,
}

impl Team {
    pub fn new(config: &TeamConfig) -> Arc<Self> {
        Arc::new(Self {
            name: config.name.clone(),
            capacity: config.inbox_capacity.max(1),
            max_message_bytes: config.max_message_bytes.max(64),
            delegate_roles: config.delegate_roles.clone(),
            mailboxes: RwLock::new(BTreeMap::new()),
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, BTreeMap<String, Mailbox>> {
        self.mailboxes.read().expect("team lock poisoned")
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, BTreeMap<String, Mailbox>> {
        self.mailboxes.write().expect("team lock poisoned")
    }

    /// Add a member. Re-registering a name replaces the entry but keeps any
    /// mail already waiting for it, so a restarting worker does not lose its
    /// queue.
    pub fn register(&self, member: Member, tasks: Option<Arc<dyn TaskSink>>) {
        let mut mailboxes = self.write();
        match mailboxes.get_mut(&member.name) {
            Some(existing) => {
                existing.member = member;
                existing.tasks = tasks;
            }
            None => {
                mailboxes.insert(
                    member.name.clone(),
                    Mailbox {
                        member,
                        messages: VecDeque::new(),
                        dropped: 0,
                        tasks,
                        signal: Arc::new(Notify::new()),
                    },
                );
            }
        }
    }

    pub fn unregister(&self, name: &str) {
        self.write().remove(name);
    }

    /// Everyone on the team, sorted by name.
    pub fn roster(&self) -> Vec<Member> {
        self.read().values().map(|m| m.member.clone()).collect()
    }

    pub fn member(&self, name: &str) -> Option<Member> {
        self.read().get(name).map(|m| m.member.clone())
    }

    pub fn len(&self) -> usize {
        self.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Handle a worker waits on to be woken when mail arrives.
    pub fn signal(&self, name: &str) -> Option<Arc<Notify>> {
        self.read().get(name).map(|m| Arc::clone(&m.signal))
    }

    /// Expand an address into concrete member names, never including the
    /// sender: an agent messaging its own role should brief its peers, not
    /// itself.
    pub fn resolve(&self, to: &Recipient, sender: &str) -> Vec<String> {
        let mailboxes = self.read();
        match to {
            Recipient::Member(name) => mailboxes
                .get(name)
                .map(|m| vec![m.member.name.clone()])
                .unwrap_or_default(),
            Recipient::Role(role) => mailboxes
                .values()
                .filter(|m| m.member.role.eq_ignore_ascii_case(role) && m.member.name != sender)
                .map(|m| m.member.name.clone())
                .collect(),
            Recipient::Everyone => mailboxes
                .values()
                .filter(|m| m.member.name != sender)
                .map(|m| m.member.name.clone())
                .collect(),
        }
    }

    /// Deliver a message, returning the recipients it reached.
    ///
    /// An address that matches nobody is an error: silently dropping a message
    /// to a misspelled teammate would have the sender believe it had
    /// coordinated when it had not.
    pub fn send(&self, mut message: TeamMessage) -> Result<Vec<String>> {
        let targets = self.resolve(&message.to, &message.from);
        if targets.is_empty() {
            return Err(MinionError::ToolFailed {
                tool: "team_send".into(),
                source_message: format!(
                    "no team member matches `{}`; call team_roster to see who exists",
                    message.to
                ),
            });
        }

        // Bound what one sender can put into every mailbox at once.
        if message.body.len() > self.max_message_bytes {
            message.body.truncate(self.max_message_bytes);
            message.body.push_str("\n[truncated]");
        }

        let mut mailboxes = self.write();
        for name in &targets {
            let Some(mailbox) = mailboxes.get_mut(name) else {
                continue;
            };
            if mailbox.messages.len() >= self.capacity {
                // Keep the newest: stale chatter has usually been overtaken.
                mailbox.messages.pop_front();
                mailbox.dropped += 1;
                warn!(
                    member = %name,
                    dropped = mailbox.dropped,
                    "team mailbox full; discarded the oldest message"
                );
            }
            mailbox.messages.push_back(message.clone());
            mailbox.signal.notify_waiters();
        }

        debug!(from = %message.from, to = %message.to, recipients = targets.len(), "team message sent");
        Ok(targets)
    }

    /// Take up to `limit` messages from a member's mailbox.
    ///
    /// Draining rather than peeking: a message the agent has read is one it has
    /// acted on, and leaving it would have every turn re-read the same mail.
    pub fn drain_inbox(&self, name: &str, limit: usize) -> Vec<TeamMessage> {
        let mut mailboxes = self.write();
        let Some(mailbox) = mailboxes.get_mut(name) else {
            return Vec::new();
        };
        let take = limit.min(mailbox.messages.len());
        mailbox.messages.drain(..take).collect()
    }

    /// `(waiting, dropped)` for a member's mailbox.
    pub fn mailbox_stats(&self, name: &str) -> (usize, u64) {
        self.read()
            .get(name)
            .map(|m| (m.messages.len(), m.dropped))
            .unwrap_or((0, 0))
    }

    /// Whether a member holding `role` may delegate work.
    pub fn may_delegate(&self, role: &str) -> bool {
        self.delegate_roles.is_empty()
            || self
                .delegate_roles
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(role))
    }

    /// Hand a task to another member, returning a ticket.
    ///
    /// The result is not awaited -- see the module docs on why blocking here
    /// deadlocks a team. It arrives later as a [`MessageKind::TaskResult`]
    /// message in the requester's inbox.
    pub async fn delegate(&self, from: &Member, to: &str, prompt: &str) -> Result<String> {
        if !self.may_delegate(&from.role) {
            return Err(MinionError::ToolRejected {
                tool: "team_delegate".into(),
                reason: format!(
                    "role `{}` is not permitted to delegate work; report back to a role that is",
                    from.role
                ),
            });
        }

        let targets = self.resolve(&Recipient::parse(to), &from.name);
        let target = targets.first().ok_or_else(|| MinionError::ToolFailed {
            tool: "team_delegate".into(),
            source_message: format!("no team member matches `{to}`; call team_roster first"),
        })?;

        // Clone the sink out of the lock: submitting is async, and holding a
        // std lock across an await is a deadlock waiting for load.
        let sink = {
            let mailboxes = self.read();
            mailboxes.get(target).and_then(|m| m.tasks.clone())
        };
        let sink = sink.ok_or_else(|| MinionError::ToolFailed {
            tool: "team_delegate".into(),
            source_message: format!("`{target}` does not accept delegated tasks"),
        })?;

        let ticket = InstanceId::generate("task").as_str().to_string();
        sink.submit(DelegatedTask {
            from: from.name.clone(),
            prompt: prompt.to_string(),
            ticket: ticket.clone(),
        })
        .await?;

        debug!(from = %from.name, to = %target, %ticket, "task delegated");
        Ok(ticket)
    }

    /// Report the team's shape for health payloads.
    pub fn describe(&self) -> serde_json::Value {
        let mailboxes = self.read();
        serde_json::json!({
            "team": self.name,
            "members": mailboxes
                .values()
                .map(|m| serde_json::json!({
                    "id": m.member.id,
                    "name": m.member.name,
                    "role": m.member.role,
                    "skills": m.member.skills,
                    "inbox": m.messages.len(),
                    "dropped": m.dropped,
                }))
                .collect::<Vec<_>>(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn team_with(capacity: usize) -> Arc<Team> {
        Team::new(&TeamConfig {
            enabled: true,
            inbox_capacity: capacity,
            ..Default::default()
        })
    }

    fn member(name: &str, role: &str) -> Member {
        Member {
            id: InstanceId::generate(name),
            name: name.to_string(),
            role: role.to_string(),
            description: format!("the {role}"),
            skills: vec![],
        }
    }

    fn note(from: &Member, to: &str, body: &str) -> TeamMessage {
        TeamMessage::new(
            from,
            Recipient::parse(to),
            MessageKind::Note,
            "subject",
            body,
        )
    }

    /// Records what it was asked to run.
    #[derive(Default)]
    struct RecordingSink {
        received: Mutex<Vec<DelegatedTask>>,
    }

    #[async_trait]
    impl TaskSink for RecordingSink {
        async fn submit(&self, task: DelegatedTask) -> Result<()> {
            self.received.lock().unwrap().push(task);
            Ok(())
        }
    }

    // -----------------------------------------------------------------
    // Roster and addressing
    // -----------------------------------------------------------------

    #[test]
    fn members_can_read_the_roster() {
        // Teammates pick recipients from this rather than from hard-coded
        // knowledge baked into a prompt.
        let team = team_with(8);
        team.register(member("alice", "leader"), None);
        team.register(member("bob", "researcher"), None);

        let roster = team.roster();
        assert_eq!(roster.len(), 2);
        assert_eq!(roster[0].name, "alice");
        assert_eq!(roster[0].description, "the leader");
        assert_eq!(roster[1].role, "researcher");
    }

    #[test]
    fn addresses_parse_into_names_roles_and_broadcast() {
        assert_eq!(Recipient::parse("alice"), Recipient::Member("alice".into()));
        assert_eq!(
            Recipient::parse("role:reviewer"),
            Recipient::Role("reviewer".into())
        );
        assert_eq!(Recipient::parse("all"), Recipient::Everyone);
        assert_eq!(Recipient::parse("Everyone"), Recipient::Everyone);
        assert_eq!(Recipient::parse("  bob  "), Recipient::Member("bob".into()));
    }

    #[test]
    fn a_role_address_reaches_every_holder_but_never_the_sender() {
        // Addressing by role is what lets a team be scaled without rewriting
        // the leader's prompt.
        let team = team_with(8);
        team.register(member("r1", "researcher"), None);
        team.register(member("r2", "researcher"), None);
        team.register(member("boss", "leader"), None);

        let reached = team.resolve(&Recipient::Role("researcher".into()), "boss");
        assert_eq!(reached, vec!["r1", "r2"]);

        let peers = team.resolve(&Recipient::Role("researcher".into()), "r1");
        assert_eq!(
            peers,
            vec!["r2"],
            "an agent should brief its peers, not itself"
        );
    }

    #[test]
    fn broadcast_reaches_everyone_except_the_sender() {
        let team = team_with(8);
        team.register(member("a", "worker"), None);
        team.register(member("b", "worker"), None);
        team.register(member("c", "worker"), None);

        assert_eq!(team.resolve(&Recipient::Everyone, "b"), vec!["a", "c"]);
    }

    // -----------------------------------------------------------------
    // Delivery
    // -----------------------------------------------------------------

    #[test]
    fn a_directed_message_reaches_only_its_recipient() {
        let team = team_with(8);
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);
        team.register(member("bob", "researcher"), None);
        team.register(member("carol", "reviewer"), None);

        let delivered = team
            .send(note(&alice, "bob", "please check the index"))
            .unwrap();
        assert_eq!(delivered, vec!["bob"]);

        let bobs = team.drain_inbox("bob", 10);
        assert_eq!(bobs.len(), 1);
        assert_eq!(bobs[0].from, "alice");
        assert_eq!(bobs[0].body, "please check the index");
        assert!(team.drain_inbox("carol", 10).is_empty());
    }

    #[test]
    fn reading_the_inbox_drains_it() {
        // Leaving mail in place would have every turn re-read the same message
        // and act on it again.
        let team = team_with(8);
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);
        team.register(member("bob", "worker"), None);

        team.send(note(&alice, "bob", "one")).unwrap();
        assert_eq!(team.drain_inbox("bob", 10).len(), 1);
        assert!(team.drain_inbox("bob", 10).is_empty(), "already read");
    }

    #[test]
    fn the_inbox_respects_the_requested_limit() {
        let team = team_with(16);
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);
        team.register(member("bob", "worker"), None);

        for i in 0..5 {
            team.send(note(&alice, "bob", &format!("msg {i}"))).unwrap();
        }

        let first = team.drain_inbox("bob", 2);
        assert_eq!(first.len(), 2);
        assert_eq!(first[0].body, "msg 0", "oldest first");
        assert_eq!(team.mailbox_stats("bob").0, 3, "the rest still waits");
    }

    #[test]
    fn messaging_a_stranger_is_an_error_not_a_silent_drop() {
        // A sender that believes it coordinated when it did not is worse than
        // one that is told to check the roster.
        let team = team_with(8);
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);

        let err = team
            .send(note(&alice, "nobody", "hello?"))
            .expect_err("unknown recipient");
        assert!(err.to_string().contains("no team member matches"));
        assert!(
            err.to_string().contains("team_roster"),
            "must say how to recover"
        );
    }

    #[test]
    fn a_full_mailbox_drops_the_oldest_and_counts_it() {
        // An agent that never reads its mail must not be able to exhaust the
        // process, and the loss must be visible.
        let team = team_with(3);
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);
        team.register(member("bob", "worker"), None);

        for i in 0..6 {
            team.send(note(&alice, "bob", &format!("msg {i}"))).unwrap();
        }

        let (waiting, dropped) = team.mailbox_stats("bob");
        assert_eq!(waiting, 3, "the mailbox stays bounded");
        assert_eq!(dropped, 3);

        let kept = team.drain_inbox("bob", 10);
        assert_eq!(kept[0].body, "msg 3", "the newest messages survive");
        assert_eq!(kept[2].body, "msg 5");
    }

    #[test]
    fn an_oversized_body_is_truncated() {
        let team = Team::new(&TeamConfig {
            max_message_bytes: 100,
            ..Default::default()
        });
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);
        team.register(member("bob", "worker"), None);

        team.send(note(&alice, "bob", &"x".repeat(10_000))).unwrap();

        let received = team.drain_inbox("bob", 1);
        assert!(
            received[0].body.len() < 200,
            "got {}",
            received[0].body.len()
        );
        assert!(received[0].body.ends_with("[truncated]"));
    }

    #[tokio::test]
    async fn a_waiting_worker_is_woken_when_mail_arrives() {
        // This is what lets a worker listen for team traffic while it is idle
        // rather than polling.
        let team = team_with(8);
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);
        team.register(member("bob", "worker"), None);

        let signal = team.signal("bob").expect("registered");
        let waiter = tokio::spawn(async move { signal.notified().await });
        tokio::task::yield_now().await;

        team.send(note(&alice, "bob", "wake up")).unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
            .await
            .expect("the waiter must be woken")
            .expect("task joins");
    }

    // -----------------------------------------------------------------
    // Delegation
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn delegation_queues_the_task_on_the_target_and_returns_a_ticket() {
        let team = team_with(8);
        let boss = member("boss", "leader");
        let sink = Arc::new(RecordingSink::default());
        team.register(boss.clone(), None);
        team.register(member("bob", "worker"), Some(sink.clone()));

        let ticket = team
            .delegate(&boss, "bob", "reindex the catalogue")
            .await
            .expect("delegates");

        assert!(!ticket.is_empty());
        let received = sink.received.lock().unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].prompt, "reindex the catalogue");
        assert_eq!(received[0].from, "boss");
        assert_eq!(
            received[0].ticket, ticket,
            "the ticket correlates the result"
        );
    }

    #[tokio::test]
    async fn delegation_can_address_a_role() {
        let team = team_with(8);
        let boss = member("boss", "leader");
        let sink = Arc::new(RecordingSink::default());
        team.register(boss.clone(), None);
        team.register(member("r1", "researcher"), Some(sink.clone()));

        team.delegate(&boss, "role:researcher", "find the source")
            .await
            .expect("delegates by role");
        assert_eq!(sink.received.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn delegation_is_refused_for_roles_that_may_not_delegate() {
        // Otherwise any worker can conscript the whole team, and one prompt
        // injection becomes all of them.
        let team = Team::new(&TeamConfig {
            delegate_roles: vec!["leader".into()],
            ..Default::default()
        });

        let sink = Arc::new(RecordingSink::default());
        let grunt = member("grunt", "worker");
        team.register(grunt.clone(), None);
        team.register(member("bob", "worker"), Some(sink.clone()));

        let err = team
            .delegate(&grunt, "bob", "do my work")
            .await
            .expect_err("not permitted");
        assert!(matches!(err, MinionError::ToolRejected { .. }));
        assert!(sink.received.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn delegating_to_a_member_that_takes_no_tasks_is_an_error() {
        let team = team_with(8);
        let boss = member("boss", "leader");
        team.register(boss.clone(), None);
        team.register(member("bulletin", "board"), None);

        let err = team
            .delegate(&boss, "bulletin", "do something")
            .await
            .expect_err("no sink");
        assert!(err.to_string().contains("does not accept delegated tasks"));
    }

    #[tokio::test]
    async fn delegating_to_a_stranger_is_an_error() {
        let team = team_with(8);
        let boss = member("boss", "leader");
        team.register(boss.clone(), None);

        let err = team
            .delegate(&boss, "ghost", "vanish")
            .await
            .expect_err("unknown member");
        assert!(err.to_string().contains("team_roster"));
    }

    // -----------------------------------------------------------------
    // Lifecycle
    // -----------------------------------------------------------------

    #[test]
    fn re_registering_a_member_keeps_its_pending_mail() {
        // A worker that restarts should not lose the queue built up for it.
        let team = team_with(8);
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);
        team.register(member("bob", "worker"), None);
        team.send(note(&alice, "bob", "still here?")).unwrap();

        team.register(member("bob", "worker"), None);

        assert_eq!(team.mailbox_stats("bob").0, 1);
    }

    #[test]
    fn unregistering_removes_a_member_from_routing() {
        let team = team_with(8);
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);
        team.register(member("bob", "worker"), None);

        team.unregister("bob");

        assert_eq!(team.len(), 1);
        assert!(team.send(note(&alice, "bob", "hello?")).is_err());
    }

    #[test]
    fn the_team_reports_its_shape_for_health_payloads() {
        let team = team_with(8);
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);
        team.register(member("bob", "worker"), None);
        team.send(note(&alice, "bob", "hi")).unwrap();

        let described = team.describe();
        assert_eq!(described["team"], "minion-team");
        assert_eq!(described["members"][1]["name"], "bob");
        assert_eq!(described["members"][1]["inbox"], 1);
    }
}
