//! Work item 20261218-1: internal searches inherited personal ripgrep flags.
//! A successful but filtered or colorized process could silently lose paths.

use super::r20261006_stored_permission_rule_isolation::fixture;
use klaus_agent_core::runtime_process::{
    remove_process_environment_var, set_process_environment_var,
};
use klaus_agent_core::runtime_values::{runtime_json, RuntimeString};
use klaus_agent_core::tools::builtins::{glob::create_glob_tool, grep::create_grep_tool};
use serde_json::json;

#[tokio::test]
async fn grep_and_glob_ignore_personal_flags_but_keep_project_filters() {
    let (directory, ctx) = fixture();
    let root = directory.0.join("work");
    let config = directory.0.join("rg.conf");
    for name in ["visible.txt", "excluded.txt", "other.rs"] {
        std::fs::write(root.join(name), "search_target").unwrap();
    }
    std::fs::write(root.join(".ignore"), "excluded.txt\nother.rs\n").unwrap();
    let key = "RIPGREP_CONFIG_PATH";
    let original = std::env::var_os(key);
    let mut results = Vec::new();
    for flags in ["", "--max-filesize=1\n", "--color=always\n"] {
        std::fs::write(&config, flags).unwrap();
        set_process_environment_var(key, &config);
        for (tool, args) in [
            (
                create_grep_tool(),
                json!({"path":root,"pattern":"search_target"}),
            ),
            (
                create_glob_tool(),
                json!({"path":root,"pattern":"visible*.txt"}),
            ),
        ] {
            let input = runtime_json::parse(&RuntimeString::from(args.to_string())).unwrap();
            results.push((flags, tool.name(), tool.call(input, &ctx, None).await));
        }
    }
    match original {
        Some(value) => set_process_environment_var(key, value),
        None => remove_process_environment_var(key),
    }
    for (flags, name, result) in results {
        let output = result.unwrap().serializable.output;
        let paths = output.get("filenames").unwrap().as_array().unwrap();
        assert_eq!(paths.len(), 1, "{name:?} {flags:?}: {output:?}");
        let path = paths[0].as_str().unwrap().try_to_utf8().unwrap();
        assert_eq!(
            std::path::Path::new(&path).file_name().unwrap(),
            "visible.txt"
        );
        assert!(!path.contains('\x1b'));
    }
}
