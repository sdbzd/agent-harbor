fn main() {
    println!("cargo:rerun-if-env-changed=GITHUB_SHA");
    println!("cargo:rerun-if-env-changed=HARBOR_BUILD_ID");
    println!("cargo:rerun-if-changed=.git/HEAD");
    if let Ok(head) = std::fs::read_to_string(".git/HEAD") {
        if let Some(reference) = head.trim().strip_prefix("ref: ") {
            println!("cargo:rerun-if-changed=.git/{reference}");
        }
    }
    let revision = std::env::var("HARBOR_BUILD_ID").ok()
        .or_else(|| std::process::Command::new("git").args(["rev-parse", "HEAD"]).output().ok()
            .filter(|o| o.status.success())
            .and_then(|o| String::from_utf8(o.stdout).ok()))
        .or_else(|| std::env::var("GITHUB_SHA").ok())
        .unwrap_or_else(|| "unknown".into());
    let revision = revision.trim();
    // Build metadata is not a secret; reject newlines and unbounded values.
    let revision = if revision.len() <= 128 && !revision.is_empty()
        && revision.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)) {
        revision
    } else { "unknown" };
    println!("cargo:rustc-env=HARBOR_BUILD_ID={revision}");
}
