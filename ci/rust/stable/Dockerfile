# The Rust toolchain image `spate-kafka`'s `tls_system_ca` builds its client in
# against the system OpenSSL, and runs that client in.
#
# It must ship libssl-dev, libssl3, ca-certificates and the `openssl` tool.
# Dependabot takes Rust releases on Debian 12. ../README.md has the account.

FROM rust:1.100.1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d
