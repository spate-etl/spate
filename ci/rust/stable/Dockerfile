# The Rust toolchain image `spate-kafka`'s `tls_system_ca` builds its client in
# against the system OpenSSL, and runs that client in.
#
# It must ship libssl-dev, libssl3, ca-certificates and the `openssl` tool.
# Dependabot takes Rust releases on Debian 12. ../README.md has the account.

FROM rust:1.100.1-bookworm@sha256:e8e9a26557403bec5a37ba8b0c3f57ec0992f984ade7dee820071ab418a86b85
