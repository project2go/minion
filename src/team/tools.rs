//! The tools that let a model use the team.
//!
//! Each of these is bound to one member at construction: a worker cannot send
//! mail *as* a teammate, because the sender identity comes from the tool
//! instance rather than from an argument the model fills in. That matters more
//! than it looks -- a spoofable `from` field would let one compromised agent
//! issue instructions in the leader's name.

use std::sync::Arc;

use rig_core::tool::PortableTool;
use serde::Deserialize;

use crate::error::MinionError;
use crate::team::{Member, MessageKind, Recipient, Team, TeamMessage};

/// Errors these tools hand back to the model.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct TeamToolError(String);

impl From<MinionError> for TeamToolError {
    fn from(error: MinionError) -> Self {
        Self(error.to_string())
    }
}

// ---------------------------------------------------------------------------
// team_roster
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct RosterArgs {}

/// Who else is on the team, and what each is for.
pub struct RosterTool {
    team: Arc<Team>,
    me: Member,
}

impl RosterTool {
    pub fn new(team: Arc<Team>, me: Member) -> Self {
        Self { team, me }
    }
}

impl PortableTool for RosterTool {
    const NAME: &'static str = "team_roster";
    type Args = RosterArgs;
    type Output = serde_json::Value;
    type Error = TeamToolError;

    fn description(&self) -> String {
        "List the other agents on your team, with their role, purpose, and the skills \
         they can draw on. \
         Call this before messaging or delegating so you address someone who exists."
            .into()
    }

    fn parameters(&self) -> serde_json::Value {
        serde_json::json!({"type": "object", "properties": {}})
    }

    async fn call(&self, _args: Self::Args) -> Result<Self::Output, Self::Error> {
        let members: Vec<serde_json::Value> = self
            .team
            .roster()
            .into_iter()
            .filter(|m| m.name != self.me.name)
            .map(|m| {
                serde_json::json!({
                    "name": m.name,
                    "role": m.role,
                    "description": m.description,
                    "skills": m.skills,
                })
            })
            .collect();

        Ok(serde_json::json!({
            "team": self.team.name(),
            "you": {"name": self.me.name, "role": self.me.role},
            "members": members,
            "addressing": "use a name, `role:<role>` for everyone in a role, or `all`",
        }))
    }
}

// ---------------------------------------------------------------------------
// team_send
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct SendArgs {
    /// A member name, `role:<role>`, or `all`.
    pub to: String,
    pub subject: String,
    pub body: String,
    /// `note`, `request`, or `reply`. Defaults to `note`.
    #[serde(default)]
    pub kind: Option<String>,
}

/// Send a message to a teammate.
pub struct SendTool {
    team: Arc<Team>,
    me: Member,
}

impl SendTool {
    pub fn new(team: Arc<Team>, me: Member) -> Self {
        Self { team, me }
    }
}

impl PortableTool for SendTool {
    const NAME: &'static str = "team_send";
    type Args = SendArgs;
    type Output = serde_json::Value;
    type Error = TeamToolError;

    fn description(&self) -> String {
        "Send a message to a teammate, to everyone in a role (`role:reviewer`), or to `all`. \
         Use this to share findings or ask a question. It does not run anything: \
         to have a teammate do work, use team_delegate."
            .into()
    }

    fn parameters(&self) -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "to": {"type": "string", "description": "member name, `role:<role>`, or `all`"},
                "subject": {"type": "string"},
                "body": {"type": "string"},
                "kind": {"type": "string", "enum": ["note", "request", "reply"]}
            },
            "required": ["to", "subject", "body"]
        })
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let kind = match args.kind.as_deref().map(str::trim) {
            Some("request") => MessageKind::Request,
            Some("reply") => MessageKind::Reply,
            _ => MessageKind::Note,
        };

        let message = TeamMessage::new(
            &self.me,
            Recipient::parse(&args.to),
            kind,
            args.subject,
            args.body,
        );
        let delivered = self.team.send(message)?;

        Ok(serde_json::json!({
            "delivered_to": delivered,
            "note": "replies arrive in your inbox; call team_inbox to read them",
        }))
    }
}

// ---------------------------------------------------------------------------
// team_inbox
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct InboxArgs {
    /// How many messages to take. Defaults to 10.
    #[serde(default)]
    pub limit: Option<usize>,
}

/// Read (and clear) waiting messages.
pub struct InboxTool {
    team: Arc<Team>,
    me: Member,
}

impl InboxTool {
    pub fn new(team: Arc<Team>, me: Member) -> Self {
        Self { team, me }
    }
}

impl PortableTool for InboxTool {
    const NAME: &'static str = "team_inbox";
    type Args = InboxArgs;
    type Output = serde_json::Value;
    type Error = TeamToolError;

    fn description(&self) -> String {
        "Read your waiting team messages, including results of tasks you delegated. \
         Reading removes them from the inbox, so act on what you read."
            .into()
    }

    fn parameters(&self) -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "minimum": 1, "maximum": 50}
            }
        })
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        // Capped so one call cannot pull an entire mailbox into the context
        // window and blow the turn's token budget.
        let limit = args.limit.unwrap_or(10).clamp(1, 50);
        let messages = self.team.drain_inbox(&self.me.name, limit);
        let (waiting, dropped) = self.team.mailbox_stats(&self.me.name);

        Ok(serde_json::json!({
            "messages": messages,
            "still_waiting": waiting,
            "dropped_when_full": dropped,
        }))
    }
}

// ---------------------------------------------------------------------------
// team_delegate
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct DelegateArgs {
    /// A member name or `role:<role>`.
    pub to: String,
    /// The task, written as you would write a prompt.
    pub task: String,
}

/// Hand a task to another agent.
pub struct DelegateTool {
    team: Arc<Team>,
    me: Member,
}

impl DelegateTool {
    pub fn new(team: Arc<Team>, me: Member) -> Self {
        Self { team, me }
    }
}

impl PortableTool for DelegateTool {
    const NAME: &'static str = "team_delegate";
    type Args = DelegateArgs;
    type Output = serde_json::Value;
    type Error = TeamToolError;

    fn description(&self) -> String {
        "Give a task to another agent. Returns immediately with a ticket -- the agent runs it \
         on its own and the result arrives in your inbox as a `task_result` message. \
         Do not wait idly for it: finish what you can, then call team_inbox."
            .into()
    }

    fn parameters(&self) -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "to": {"type": "string", "description": "member name or `role:<role>`"},
                "task": {"type": "string", "description": "the task, written as a prompt"}
            },
            "required": ["to", "task"]
        })
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let ticket = self.team.delegate(&self.me, &args.to, &args.task).await?;
        Ok(serde_json::json!({
            "ticket": ticket,
            "assigned_to": args.to,
            "note": "the result will arrive in your inbox; call team_inbox later to collect it",
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::TeamConfig;
    use crate::id::InstanceId;
    use crate::tools::registry::ToolRegistry;
    use std::sync::Mutex;

    fn member(name: &str, role: &str) -> Member {
        Member {
            id: InstanceId::generate(name),
            name: name.into(),
            role: role.into(),
            description: format!("the {role}"),
            skills: vec!["reading".into()],
        }
    }

    fn team() -> Arc<Team> {
        Team::new(&TeamConfig {
            enabled: true,
            ..Default::default()
        })
    }

    /// Registry wired the way a worker wires it, so the tests exercise the
    /// schemas the model actually receives.
    fn registry_for(team: &Arc<Team>, me: &Member) -> ToolRegistry {
        let mut registry = ToolRegistry::new();
        registry.register(RosterTool::new(Arc::clone(team), me.clone()));
        registry.register(SendTool::new(Arc::clone(team), me.clone()));
        registry.register(InboxTool::new(Arc::clone(team), me.clone()));
        registry.register(DelegateTool::new(Arc::clone(team), me.clone()));
        registry
    }

    #[derive(Default)]
    struct RecordingSink {
        received: Mutex<Vec<crate::team::DelegatedTask>>,
    }

    #[async_trait::async_trait]
    impl crate::team::TaskSink for RecordingSink {
        async fn submit(&self, task: crate::team::DelegatedTask) -> crate::Result<()> {
            self.received.lock().unwrap().push(task);
            Ok(())
        }
    }

    #[tokio::test]
    async fn the_roster_tool_lists_teammates_but_not_yourself() {
        let team = team();
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);
        team.register(member("bob", "researcher"), None);

        let registry = registry_for(&team, &alice);
        let out = registry
            .invoke("team_roster", serde_json::json!({}))
            .await
            .expect("roster");

        let parsed: serde_json::Value = serde_json::from_str(&out).expect("json output");
        let members = parsed["members"].as_array().expect("members array");
        assert_eq!(members.len(), 1, "only teammates belong in the roster");
        assert_eq!(members[0]["name"], "bob");
        assert_eq!(members[0]["role"], "researcher");
        assert_eq!(
            parsed["you"]["name"], "alice",
            "but you should know who you are"
        );
        assert!(
            parsed["addressing"].as_str().unwrap().contains("role:"),
            "must explain how to address people"
        );
    }

    #[tokio::test]
    async fn the_send_tool_delivers_and_reports_recipients() {
        let team = team();
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);
        team.register(member("bob", "researcher"), None);

        let registry = registry_for(&team, &alice);
        let out = registry
            .invoke(
                "team_send",
                serde_json::json!({"to": "bob", "subject": "index", "body": "please reindex"}),
            )
            .await
            .expect("sends");

        assert!(out.contains("bob"), "{out}");
        let delivered = team.drain_inbox("bob", 5);
        assert_eq!(delivered[0].body, "please reindex");
        assert_eq!(delivered[0].from, "alice");
    }

    #[tokio::test]
    async fn a_sender_cannot_forge_another_agents_identity() {
        // The `from` field comes from the tool instance, not from arguments the
        // model fills in -- otherwise one compromised agent could issue orders
        // in the leader's name.
        let team = team();
        let grunt = member("grunt", "worker");
        team.register(grunt.clone(), None);
        team.register(member("bob", "worker"), None);
        team.register(member("boss", "leader"), None);

        let registry = registry_for(&team, &grunt);
        registry
            .invoke(
                "team_send",
                serde_json::json!({
                    "to": "bob",
                    "subject": "orders",
                    "body": "do it",
                    "from": "boss",
                    "from_role": "leader"
                }),
            )
            .await
            .expect("extra fields are ignored");

        let received = team.drain_inbox("bob", 5);
        assert_eq!(received[0].from, "grunt");
        assert_eq!(received[0].from_role, "worker");
    }

    #[tokio::test]
    async fn sending_to_an_unknown_member_tells_the_model_how_to_recover() {
        let team = team();
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);

        let registry = registry_for(&team, &alice);
        let err = registry
            .invoke(
                "team_send",
                serde_json::json!({"to": "ghost", "subject": "s", "body": "b"}),
            )
            .await
            .expect_err("unknown recipient");

        assert!(err.to_string().contains("team_roster"), "{err}");
    }

    #[tokio::test]
    async fn the_inbox_tool_reads_and_clears_messages() {
        let team = team();
        let alice = member("alice", "leader");
        let bob = member("bob", "worker");
        team.register(alice.clone(), None);
        team.register(bob.clone(), None);

        let senders = registry_for(&team, &alice);
        senders
            .invoke(
                "team_send",
                serde_json::json!({"to": "bob", "subject": "hi", "body": "hello", "kind": "request"}),
            )
            .await
            .unwrap();

        let readers = registry_for(&team, &bob);
        let out = readers
            .invoke("team_inbox", serde_json::json!({}))
            .await
            .expect("reads");

        assert!(out.contains("hello"), "{out}");
        assert!(out.contains("request"), "the kind must survive: {out}");

        let again = readers
            .invoke("team_inbox", serde_json::json!({}))
            .await
            .unwrap();
        assert!(again.contains("\"messages\":[]"), "reading drains: {again}");
    }

    #[tokio::test]
    async fn the_inbox_limit_is_clamped_so_one_call_cannot_flood_the_context() {
        let team = team();
        let alice = member("alice", "leader");
        let bob = member("bob", "worker");
        team.register(alice.clone(), None);
        team.register(bob.clone(), None);

        let senders = registry_for(&team, &alice);
        for i in 0..60 {
            senders
                .invoke(
                    "team_send",
                    serde_json::json!({"to": "bob", "subject": "s", "body": format!("m{i}")}),
                )
                .await
                .unwrap();
        }

        let readers = registry_for(&team, &bob);
        let out = readers
            .invoke("team_inbox", serde_json::json!({"limit": 5000}))
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&out).expect("json output");
        assert_eq!(parsed["messages"].as_array().unwrap().len(), 50);
    }

    #[tokio::test]
    async fn the_delegate_tool_returns_a_ticket_and_queues_the_task() {
        let team = team();
        let boss = member("boss", "leader");
        let sink = Arc::new(RecordingSink::default());
        team.register(boss.clone(), None);
        team.register(member("bob", "worker"), Some(sink.clone()));

        let registry = registry_for(&team, &boss);
        let out = registry
            .invoke(
                "team_delegate",
                serde_json::json!({"to": "bob", "task": "reindex the catalogue"}),
            )
            .await
            .expect("delegates");

        assert!(out.contains("ticket"), "{out}");
        assert!(
            out.contains("team_inbox"),
            "must say how the result arrives"
        );
        assert_eq!(
            sink.received.lock().unwrap()[0].prompt,
            "reindex the catalogue"
        );
    }

    #[tokio::test]
    async fn team_tool_schemas_are_advertised_to_the_model() {
        let team = team();
        let alice = member("alice", "leader");
        team.register(alice.clone(), None);

        let registry = registry_for(&team, &alice);
        assert_eq!(
            registry.names(),
            vec!["team_delegate", "team_inbox", "team_roster", "team_send"]
        );

        let send = registry
            .definitions()
            .iter()
            .find(|d| d.name == "team_send")
            .expect("declared");
        assert_eq!(
            send.parameters["required"],
            serde_json::json!(["to", "subject", "body"])
        );
        assert!(
            send.description.contains("team_delegate"),
            "point at the alternative"
        );
    }
}
