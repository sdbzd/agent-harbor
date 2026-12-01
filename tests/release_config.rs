use free_agent_gateway::config::Config;

const BASE: &str = "server: {}\nproviders:\n  local:\n    type: openai_compatible\n    base_url: http://127.0.0.1:8080/v1\n    keys: [local-only]\n";

#[test]
fn omitted_sections_have_usable_defaults() {
    let cfg = Config::from_str_yaml(BASE).unwrap();
    assert_eq!(cfg.state.state_file, "state.json");
    assert_eq!(cfg.state.save_interval_seconds, 30);
    assert!(cfg.watcher.interval_seconds > 0);
    assert!(!cfg.cors.allowed_methods.is_empty());
}

#[test]
fn rejects_empty_explicit_auth_and_unsafe_listener() {
    assert!(Config::from_str_yaml(&format!("{BASE}auth:\n  management_token: ''\n")).is_err());
    assert!(Config::from_str_yaml(&BASE.replace("server: {}", "server: {host: '0.0.0.0'}")).is_err());
    assert!(Config::from_str_yaml(&format!("{BASE}auth:\n  allow_loopback_anonymous: false\n")).is_err());
}

#[test]
fn rejects_non_http_and_credential_url() {
    assert!(Config::from_str_yaml(&BASE.replace("http://127.0.0.1:8080/v1", "file:///tmp/a")).is_err());
    assert!(Config::from_str_yaml(&BASE.replace("http://127.0.0.1:8080/v1", "https://user:secret@example.com/v1")).is_err());
}

#[test]
fn rejects_zero_save_interval() {
    assert!(Config::from_str_yaml(&format!("{BASE}state:\n  save_interval_seconds: 0\n")).is_err());
}

#[test]
fn stream_completion_policies_are_opt_in_and_validated() {
    use free_agent_gateway::config::StreamEndPolicy;
    let default_cfg = Config::from_str_yaml(BASE).unwrap();
    assert!(default_cfg.routing.stream_end_policies.is_empty());
    let cfg = Config::from_str_yaml(&format!("{BASE}routing:\n  stream_end_policies:\n    local: clean_eof_text\n")).unwrap();
    assert_eq!(cfg.routing.stream_end_policies.get("local"), Some(&StreamEndPolicy::CleanEofText));
    assert!(Config::from_str_yaml(&format!("{BASE}routing:\n  stream_end_policies:\n    local: anything_goes\n")).is_err());
}

#[test]
fn confirmed_free_models_rejects_unknown_channels_and_wildcards() {
    let parse = |entries: &str| {
        Config::from_str_yaml(&format!("{BASE}routing:\n  confirmed_free_models:\n{entries}\n"))
    };
    let config = parse("    local: []").unwrap();
    assert!(config.routing.confirmed_free_models["local"].is_empty());
    assert!(parse("    locla: [model]").is_err());
    assert!(parse("    local: ['*']").is_err());
}
