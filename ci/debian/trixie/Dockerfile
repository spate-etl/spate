# The client image `spate-kafka`'s `tls_system_ca` runs its clients in.
#
# It runs the test binary built on the host, so its glibc must be at least the
# newest version that binary references, and it must ship libz and libgcc_s.
# Dependabot takes Debian 13 point releases. ../README.md has the account.

FROM debian:13.8-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
