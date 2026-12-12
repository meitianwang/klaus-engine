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
        .filter(char::is_ascii_alphanumeric)
        .flat_map(char::to_lowercase)
        .collect()
}

/// Match complete namespace segments, choosing the longest declared prefix.
/// A similar name in another server is never a fallback routing destination.
pub fn matching_namespace<'a>(
    name: &RuntimeString,
    namespaces: &'a [PendingMcpNamespace],
) -> Option<&'a PendingMcpNamespace> {
    let name = name.try_to_utf8().ok()?;
    let segments: Vec<_> = name
        .replace('.', "__")
        .split("__")
        .map(comparable)
        .collect();
    namespaces
        .iter()
        .filter_map(|namespace| {
            let raw = namespace.name.try_to_utf8().ok()?;
            let prefix: Vec<_> = raw.split("__").map(comparable).collect();
            (segments.len() > prefix.len() && prefix.iter().zip(&segments).all(|(a, b)| a == b))
                .then_some((prefix.len(), namespace))
        })
        .max_by_key(|(len, _)| *len)
        .map(|(_, namespace)| namespace)
}

/// Exact names win; a normalized spelling is usable only when unambiguous.
pub fn find_tool(
    tools: &[std::sync::Arc<dyn crate::types::tool::Tool>],
    name: &RuntimeString,
) -> Option<std::sync::Arc<dyn crate::types::tool::Tool>> {
    if let Some(tool) = tools.iter().find(|tool| tool.name() == *name) {
        return Some(tool.clone());
    }
    let wanted = comparable(&name.try_to_utf8().ok()?);
    let mut found = tools.iter().filter(|tool| {
        tool.name()
            .try_to_utf8()
            .is_ok_and(|raw| comparable(&raw) == wanted)
    });
    let first = found.next()?.clone();
    found.next().is_none().then_some(first)
}

#[cfg(test)]
mod tests {
    use super::*;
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
}
