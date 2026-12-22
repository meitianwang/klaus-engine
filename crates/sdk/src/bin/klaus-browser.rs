#[cfg(test)]
#[path = "../../../test_profile.rs"]
mod test_profile;

fn main() {
    std::process::exit(i32::from(klaus_agent_sdk::run_browser_cli_main()));
}
