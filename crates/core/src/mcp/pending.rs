//! Namespace-scoped discovery of tools that may arrive after a request starts.

use crate::runtime_values::RuntimeString;

/// A declared server is authoritative even before its tool definitions arrive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingMcpNamespace {
    pub name: RuntimeString,
    pub pending: bool,
    pub failure: Option<RuntimeString>,
}

pub(crate) fn comparable(value: &str) -> String {
    value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '_' || character == '$' {
                character.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect()
}

fn normalized_segments(value: &str) -> Vec<String> {
    value
        .replace('.', "__")
        .split("__")
        .map(comparable)
        .collect()
}

/// Format a namespace-readiness lookup token for `await_tool` when waiting for
/// a pending namespace's tools to arrive without naming one specific tool.
pub fn namespace_ready_query(namespace: &RuntimeString) -> RuntimeString {
    namespace.concat(&RuntimeString::from("__"))
}

/// Extract the declared namespace name if `query` is a namespace-readiness token.
pub fn parse_namespace_ready_query(query: &RuntimeString) -> Option<RuntimeString> {
    let utf8 = query.try_to_utf8().ok()?;
    let namespace = utf8.strip_suffix("__")?;
    if namespace.is_empty() {
        return None;
    }
    Some(RuntimeString::from(namespace))
}

/// Match complete namespace segments, choosing the longest declared prefix.
/// A similar name in another server is never a fallback routing destination.
pub fn matching_namespace<'a>(
    name: &RuntimeString,
    namespaces: &'a [PendingMcpNamespace],
) -> Option<&'a PendingMcpNamespace> {
    let name = name.try_to_utf8().ok()?;
    let spelling = name.replace('.', "__");
    let segments = normalized_segments(&name);
    let mut matches = namespaces
        .iter()
        .filter_map(|namespace| {
            let raw = namespace.name.try_to_utf8().ok()?;
            let prefix: Vec<_> = raw.split("__").map(comparable).collect();
            (name.starts_with(&format!("{raw}__"))
                || (segments.len() > prefix.len()
                    && prefix.iter().zip(&segments).all(|(a, b)| a == b)))
            .then_some((prefix.len(), namespace))
        })
        .collect::<Vec<_>>();
    matches.sort_by_key(|(length, _)| std::cmp::Reverse(*length));
    let (length, namespace) = matches.first()?;
    if let Some((_, exact)) = matches
        .iter()
        .take_while(|(candidate_length, _)| candidate_length == length)
        .find(|(_, namespace)| {
            namespace.name.try_to_utf8().is_ok_and(|raw| {
                name.starts_with(&format!("{raw}__")) || spelling.starts_with(&format!("{raw}__"))
            })
        })
    {
        return Some(exact);
    }
    if matches
        .get(1)
        .is_some_and(|(other_length, _)| other_length == length)
    {
        return None;
    }
    Some(namespace)
}

/// Exact names win; a normalized spelling is usable only when unambiguous.
pub fn find_tool(
    tools: &[std::sync::Arc<dyn crate::types::tool::Tool>],
    name: &RuntimeString,
) -> Option<std::sync::Arc<dyn crate::types::tool::Tool>> {
    if let Some(tool) = tools.iter().find(|tool| tool.name() == *name) {
        return Some(tool.clone());
    }
    let wanted = normalized_segments(&name.try_to_utf8().ok()?);
    let mut found = tools.iter().filter(|tool| {
        tool.name()
            .try_to_utf8()
            .is_ok_and(|raw| raw.split("__").map(comparable).collect::<Vec<_>>() == wanted)
    });
    let first = found.next()?.clone();
    found.next().is_none().then_some(first)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_values::RuntimeJson;
    use crate::types::errors::ToolError;
    use crate::types::tool::{Tool, ToolContext, ToolProgress, ToolResult};

    struct NamedTool(&'static str);
    #[async_trait::async_trait]
    impl Tool for NamedTool {
        fn static_name(&self) -> &str {
            self.0
        }
        fn static_description(&self) -> &str {
            "Named discovery fixture"
        }
        fn input_schema(&self) -> RuntimeJson {
            RuntimeJson::Null
        }
        fn is_enabled(&self) -> bool {
            true
        }
        fn is_concurrency_safe(&self, _: &RuntimeJson) -> bool {
            true
        }
        fn is_read_only(&self, _: &RuntimeJson) -> bool {
            true
        }
        async fn call(
            &self,
            _: RuntimeJson,
            _: &ToolContext,
            _: Option<ToolProgress>,
        ) -> Result<ToolResult, ToolError> {
            unreachable!("discovery does not execute a tool")
        }
    }
    #[test]
    fn namespace_matching_is_segment_bounded_and_longest_first() {
        let namespaces = vec![
            PendingMcpNamespace {
                name: "mcp__docs".into(),
                pending: true,
                failure: None,
            },
            PendingMcpNamespace {
                name: "mcp__docs__archive".into(),
                pending: true,
                failure: None,
            },
        ];
        assert_eq!(
            matching_namespace(&"MCP.Docs.Archive.Search".into(), &namespaces)
                .unwrap()
                .name,
            "mcp__docs__archive"
        );
        assert!(matching_namespace(&"mcp__docs_other__search".into(), &namespaces).is_none());
        assert!(matching_namespace(&"mcp__docs".into(), &namespaces).is_none());
    }

    #[test]
    fn namespace_aliases_preserve_boundaries_and_refuse_ambiguous_servers() {
        let namespaces =
            ["mcp__foo_bar", "mcp__foobar", "mcp__foo-bar"].map(|name| PendingMcpNamespace {
                name: name.into(),
                pending: true,
                failure: None,
            });
        assert_eq!(
            matching_namespace(&"mcp__foo_bar__search".into(), &namespaces)
                .unwrap()
                .name,
            "mcp__foo_bar"
        );
        assert_eq!(
            matching_namespace(&"MCP.Foobar.Search".into(), &namespaces)
                .unwrap()
                .name,
            "mcp__foobar"
        );
        assert!(matching_namespace(&"MCP.Foo_Bar.Search".into(), &namespaces).is_none());
        assert!(matching_namespace(&"mcp__foo__bar__search".into(), &namespaces).is_none());
        let nested = ["mcp__docs", "mcp__Docs__Archive"].map(|name| PendingMcpNamespace {
            name: name.into(),
            pending: true,
            failure: None,
        });
        assert_eq!(
            matching_namespace(&"mcp__docs__archive__read".into(), &nested)
                .unwrap()
                .name,
            "mcp__Docs__Archive"
        );
        let dotted = [PendingMcpNamespace {
            name: "mcp__foo.bar".into(),
            pending: true,
            failure: None,
        }];
        assert_eq!(
            matching_namespace(&"mcp__foo.bar__read".into(), &dotted)
                .unwrap()
                .name,
            "mcp__foo.bar"
        );
    }

    #[test]
    fn normalized_tool_lookup_cannot_join_or_erase_namespace_segments() {
        let tools: Vec<std::sync::Arc<dyn Tool>> =
            vec![std::sync::Arc::new(NamedTool("mcp__foobar__read"))];
        assert!(find_tool(&tools, &"mcp__foo__bar__read".into()).is_none());
        assert!(find_tool(&tools, &"mcp__foo_bar__read".into()).is_none());
        assert!(find_tool(&tools, &"MCP.Foobar.Read".into()).is_some());
        let tools: Vec<std::sync::Arc<dyn Tool>> = vec![
            std::sync::Arc::new(NamedTool("mcp__foo-bar__read")),
            std::sync::Arc::new(NamedTool("mcp__foo_bar__read")),
        ];
        assert!(find_tool(&tools, &"MCP.Foo_Bar.Read".into()).is_none());
        assert_eq!(
            find_tool(&tools, &"mcp__foo_bar__read".into())
                .unwrap()
                .name(),
            "mcp__foo_bar__read"
        );
    }

    #[test]
    fn namespace_ready_query_matches_its_own_namespace_only() {
        let namespaces = vec![
            PendingMcpNamespace {
                name: "mcp__docs".into(),
                pending: true,
                failure: None,
            },
            PendingMcpNamespace {
                name: "mcp__docs__archive".into(),
                pending: true,
                failure: None,
            },
        ];
        let docs_token = namespace_ready_query(&"mcp__docs".into());
        assert_eq!(
            parse_namespace_ready_query(&docs_token),
            Some("mcp__docs".into())
        );
        assert_eq!(
            matching_namespace(&docs_token, &namespaces).unwrap().name,
            "mcp__docs"
        );
        let archive_token = namespace_ready_query(&"mcp__docs__archive".into());
        assert_eq!(
            parse_namespace_ready_query(&archive_token),
            Some("mcp__docs__archive".into())
        );
        assert_eq!(
            matching_namespace(&archive_token, &namespaces)
                .unwrap()
                .name,
            "mcp__docs__archive"
        );
        assert_eq!(parse_namespace_ready_query(&"mcp__docs__read".into()), None);
    }
}
