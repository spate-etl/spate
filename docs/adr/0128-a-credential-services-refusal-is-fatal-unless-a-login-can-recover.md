---
description: "A 401 or 403 from a service a connector gets credentials from is fatal, unless the service also gives it to a login that can recover. Supersedes ADR-0081."
---

# ADR-0128 — A credential service's refusal is fatal, unless the same answer reaches a login that can recover

- **Status:** accepted
- **Date:** 2026-12-12
- **Supersedes:**
  [ADR-0081](0081-a-rejected-credential-or-tls-handshake-is-fatal-unless-throttled.md)
- **Superseded by:** —

## Context and problem statement

[ADR-0081](0081-a-rejected-credential-or-tls-handshake-is-fatal-unless-throttled.md)
makes a 401 or 403 from the service a connector talks to fatal, and keeps a
failure to fetch or refresh credentials retryable. Some connectors get their
credentials from a second service first. The SQS feed assumes a role through
STS, and takes the role an SSO profile names from SSO. STS refusing a role, or
SSO refusing a role the login is not assigned, does not resolve without a
change to the role or the assignment. Under ADR-0081 both retry on every load,
and the only sign is a warning per load. SSO also answers 401 to an expired
access token. aws-config sends an expired token after a token refresh fails,
and a later load can refresh it.

## Considered options

- Keep every answer from a credential service retryable, as ADR-0081 does
- Treat a credential service's 401 or 403 as a rejection, with no exception
- Treat it as a rejection, except an answer the service also gives to a login
  that can still recover, which the connector names

## Decision outcome

Chosen option: "Treat it as a rejection, except an answer the service also
gives to a login that can still recover", because a credential service refusing
a role or a permission is the refusal ADR-0081 makes fatal at the service
itself, and an answer a later load can clear is not a rejection.

A rejection is identifiable when the client meets one of:

- a certificate its own TLS stack fails to verify;
- a fatal TLS alert from the server that names the certificate, the
  credential or the negotiation, such as `bad_certificate`, `unknown_ca`,
  `certificate_required` or `handshake_failure`;
- no protocol version, cipher suite or other handshake parameter in common
  with the server;
- an authentication or authorization error code from the server;
- an HTTP 401 or 403 from the service the connector talks to, or from a
  service it obtains credentials from, unless the error code names throttling
  or a limit that clears by itself.

A connector may retry a credential service's 401 or 403 that the service also
gives to a login that can still recover. Its security section names each such
answer.

Everything else stays retryable: any other failure to fetch or refresh
credentials, a connection reset, closed or timed out during the handshake, a
malformed TLS message, and an alert such as `internal_error` that names none
of those.

Keeping every credential service's answer retryable was rejected because a
refused role then retries forever, with no error that stops the pipeline and
names the cause. A rejection with no exception was rejected because SSO's 401
reaches the feed after any failed token refresh, so one transient failure of
the token service would stop the pipeline. ADR-0081's reasons for rejecting
its other options stand.

### Consequences

- Good, because a refused role stops the pipeline at connect, with the
  credential service's error code in the error.
- Good, because one rule still describes every connector, and each answer a
  connector retries is named on its page.
- Bad, because a revoked SSO login retries forever, with one warning per load.
- Bad, because a credential source whose refusal carries no type stays
  retryable unless the connector reads its text. A failed `credential_process`
  and the container credentials endpoint's refusal are such sources for the
  SQS feed.
- Bad, because instance metadata's refusal carries a typed status and still
  retries in the SQS feed. #2729 asks whether it should be a rejection.

ADR-0081's other consequences stand.

### Confirmation

Each connector's classification tests pin its own cases.
`a_refusal_in_a_credentials_load_is_fatal` in `crates/spate-sqs/src/queue.rs`
pins the STS and SSO answers.
`an_sso_403_fails_connect_as_refused_and_its_401_as_unavailable` in
`crates/spate-sqs/src/feed/tests.rs` pins SSO's 401 exception through the
AWS SDK's profile provider. Nothing checks a new connector against the rule.

## More information

- Landed in the pull request that closed #2723. The STS case reached the
  securing hub in #2724, before this record.
- Instance metadata's 403 became a rejection in the SQS feed in the pull
  request that closed #2729. Its 401 stays retried.
- A credential service's 401 or 403 became a rejection in the S3 source in the
  pull request that closed #2733. That includes instance metadata's 401,
  because `object_store` takes a new session token on every fetch, and the
  container credentials endpoint, whose answer the source reads from the
  error text.
- Since the pull request that closed #2924 (2026-12-25), the AWS SDK in the SQS
  feed no longer sends an expired SSO token after a failed refresh. SSO's 401
  there means a login revoked before its token expired, and it stays retried.
- [ADR-0081](0081-a-rejected-credential-or-tls-handshake-is-fatal-unless-throttled.md)
  — the rule this extends to credential services.
- [Securing connections](../user-guide/03-guides/securing-connections.mdx) —
  what each class of failure does at runtime.
- [SQS feed → Security](../user-guide/04-connectors/feeds/sqs/README.mdx#security-credentials-permissions-and-tls)
  — the answers the SQS feed retries.
- [S3 source → Security](../user-guide/04-connectors/sources/s3/README.mdx#security-credentials-and-region)
  — the answers the S3 source stops on.
