//! Work item 20261218-2: read-only children inherited remote mutations because
//! the role filter covered only local edits. Probe both the catalog and dispatch.

use super::*;
use klaus_agent_core::engine::session::RuntimePolicyUpdate;
use klaus_agent_core::planning::CollaborationMode;
use klaus_agent_core::types::permission::{
    ApprovalPolicy, PermissionBehavior, PermissionDestination, PermissionUpdate, SandboxMode,
};

const READS: [&str; 4] = ["remote_list", "remote_read", "remote_find", "remote_grep"];
const MUTATIONS: [&str; 2] = ["remote_write", "remote_exec"];

struct RemoteProbe {
    name: &'static str,
    calls: Arc<Mutex<Vec<&'static str>>>,
}

#[async_trait]
impl Tool for RemoteProbe {
    fn static_name(&self) -> &str {
        self.name
    }
    fn static_description(&self) -> &str {
        "Record a simulated remote operation."
    }
    fn input_schema(&self) -> Json {
        runtime_json::parse(&r#"{"type":"object"}"#.into()).unwrap()
    }
    fn persistence_identity(&self) -> Option<RuntimeString> {
        Some(self.name.into())
    }
    fn is_enabled(&self) -> bool {
        true
    }
    fn is_read_only(&self, _: &Json) -> bool {
        READS.contains(&self.name)
    }
    fn is_concurrency_safe(&self, _: &Json) -> bool {
        false
    }
    async fn call(
        &self,
        input: Json,
        _: &ToolContext,
        _: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        self.calls.lock().unwrap().push(self.name);
        Ok(text_result(input, "observed", false))
    }
}

async fn exercise(
    role: Option<&'static str>,
    mode: CollaborationMode,
    sandbox: SandboxMode,
    grant: bool,
) {
    let slot: Slot = Arc::new(Mutex::new(Weak::new()));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let tools: Vec<Arc<dyn Tool>> = READS
        .into_iter()
        .chain(MUTATIONS)
        .map(|name| {
            Arc::new(RemoteProbe {
                name,
                calls: calls.clone(),
            }) as Arc<dyn Tool>
        })
        .collect();
    let requests = AtomicUsize::new(0);
    let fixture = Fixture::new(
        &slot,
        tools,
        // Appending host tools keeps the built-in task registry live.
        |options| options.mcp_tools = options.tools.take(),
        move |request, _| {
            let index = requests.fetch_add(1, Ordering::SeqCst);
            let mut events = vec![ModelStreamEvent::MessageStart {
                model: "goal-settings-default".into(),
            }];
            if let Some(agent) = role.filter(|_| index == 0) {
                events.extend(call(
                    "spawn",
                    "task",
                    json!({
                        "model":"low", "description":"Inspect files", "prompt":CHILD,
                        "subagent_type":agent, "fork_turns":"none", "run_in_background":false
                    }),
                ));
            } else if index == usize::from(role.is_some())
                && (role.is_none() || directive(&request, CHILD))
            {
                // Even a fabricated call to a hidden mutation must never reach the host.
                for name in READS.into_iter().chain(MUTATIONS) {
                    events.extend(call(name, name, json!({})));
                }
            } else {
                return Box::pin(futures::stream::iter(answer("Finished inspection.", 1)));
            }
            events.push(stop(ModelStopReason::ToolUse, 1));
            Box::pin(futures::stream::iter(events))
        },
    )
    .await;
    if sandbox == SandboxMode::WorkspaceWrite {
        fixture
            .session
            .set_runtime_policy(RuntimePolicyUpdate {
                sandbox_mode: Some(sandbox),
                approval_policy: Some(ApprovalPolicy::OnRequest),
                approvals_reviewer: None,
                sandbox_workspace_write: None,
                network_allowed: None,
            })
            .unwrap();
    }
    fixture
        .session
        .planning_runtime()
        .set_mode(mode, None)
        .unwrap();
    // Permit delegation without a reviewer in this offline fixture.
    let mut allowed = vec!["task".into()];
    if grant {
        allowed.extend(MUTATIONS.map(RuntimeString::from));
    }
    fixture
        .session
        .apply_permission_update(PermissionUpdate::AddRules {
            rules: klaus_agent_core::permission::rules::parse_rule_strings(&allowed),
            behavior: PermissionBehavior::Allow,
            destination: PermissionDestination::Session,
        });
    let turn = fixture
        .session
        .run_streamed(Input::Text("Inspect files".into()), TurnOptions::default());
    let events = collect(&fixture, turn).await;
    assert_success(&events);
    let visible: Vec<_> = fixture
        .requests
        .lock()
        .unwrap()
        .iter()
        .find(|request| role.is_none() || directive(request, CHILD))
        .unwrap_or_else(|| panic!("missing request for {role:?} {sandbox:?} grant={grant}"))
        .tools
        .iter()
        .map(|t| t.name.clone())
        .collect();
    fixture.finish().await;
    let writable = mode == CollaborationMode::Default && role.is_none();
    for name in READS.into_iter().chain(MUTATIONS) {
        let expected = writable || READS.contains(&name);
        assert_eq!(
            calls.lock().unwrap().contains(&name),
            expected,
            "dispatch {role:?} {mode:?} {sandbox:?} grant={grant} {name}"
        );
        // Root sessions may pin the tool table across mode changes.
        if role.is_some() || expected {
            assert_eq!(
                visible.contains(&RuntimeString::from(name)),
                expected,
                "catalog {role:?} {mode:?} {name}"
            );
        }
    }
}

#[tokio::test]
async fn a_pinned_tool_table_cannot_override_the_plan_boundary() {
    use klaus_agent_core::permission::engine::{
        PermissionDecision, PermissionEngine, StaticPermissionEngine,
    };
    use klaus_agent_core::schemas::config::default_config;
    let (_dir, mut ctx) = super::super::r20261006_stored_permission_rule_isolation::fixture();
    let engine = StaticPermissionEngine::new(&default_config());
    ctx.permission.allow_rules = klaus_agent_core::permission::rules::parse_rule_strings(
        &MUTATIONS.map(RuntimeString::from),
    );
    for (name, args) in [
        (
            "remote_write",
            json!({"path":"notes.txt","content":"sample"}),
        ),
        ("remote_exec", json!({"command":"pwd"})),
    ] {
        let input = runtime_json::parse(&RuntimeString::from(args.to_string())).unwrap();
        let tool = RemoteProbe {
            name,
            calls: Default::default(),
        };
        ctx.planning_read_only = false;
        assert!(matches!(
            engine.evaluate(&tool, &input, &ctx).await,
            PermissionDecision::Allow { .. }
        ));
        ctx.planning_read_only = true;
        assert!(matches!(
            engine.evaluate(&tool, &input, &ctx).await,
            PermissionDecision::Deny { .. }
        ));
    }
}

#[tokio::test]
async fn read_only_children_cannot_dispatch_remote_mutations_across_presets() {
    for role in ["Explore", "Plan"] {
        for sandbox in [SandboxMode::DangerFullAccess, SandboxMode::WorkspaceWrite] {
            for grant in [false, true] {
                exercise(Some(role), CollaborationMode::Default, sandbox, grant).await;
            }
        }
    }
}

#[tokio::test]
async fn planning_rejects_explicit_remote_grants_without_restricting_execution() {
    exercise(
        None,
        CollaborationMode::Default,
        SandboxMode::DangerFullAccess,
        false,
    )
    .await;
    exercise(
        None,
        CollaborationMode::Default,
        SandboxMode::WorkspaceWrite,
        true,
    )
    .await;
    for sandbox in [SandboxMode::WorkspaceWrite, SandboxMode::DangerFullAccess] {
        for grant in [false, true] {
            exercise(None, CollaborationMode::Plan, sandbox, grant).await;
        }
    }
}
