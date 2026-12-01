# Security policy

This is a pre-release project. Do not expose the gateway directly to untrusted networks. Keep management and inference tokens independent and strong, bind to loopback by default, use TLS for remote access, and restrict filesystem permissions on configuration, keys and state files. Use only authorized upstream credentials. Never include raw credentials, prompts, state or databases in public bug reports.

Report vulnerabilities privately via the repository's GitHub Security advisory feature, if enabled. If private reporting is unavailable, request a private reporting channel without exposing vulnerability details or secrets in a public issue. The maintainer should enable private vulnerability reporting before declaring a stable release.
