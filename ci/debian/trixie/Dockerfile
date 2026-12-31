# The client image `spate-kafka`'s `tls_system_ca` runs its clients in.
#
# It runs the test binary built on the host, so its glibc must be at least the
# newest version that binary references, and it must ship libz and libgcc_s.
# Dependabot takes Debian 13 point releases. ../README.md has the account.

FROM debian:13.8-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
