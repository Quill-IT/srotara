# Production security configuration

Start from `config/srotara.production.example.yaml`. Production validation fails before binding or
publishing readiness unless the data and administration listeners both have TLS, the administration
listener is distinct, authentication is required, and at least one `admin` identity exists.

## Identities

A principal has:

- a stable, non-secret `id`;
- a `tenant`;
- `reader`, `writer`, or `admin` role;
- at least one bearer-token digest or client-certificate digest;
- a requests-per-second ceiling.

Generate bearer tokens with a cryptographically secure secret manager. Put only the lowercase
SHA-256 digest in YAML, and deliver the clear token to the driver through its secret mechanism.
Clients send it as `authorization: Bearer TOKEN` gRPC metadata. Tokens in URLs are unsupported.

For mTLS identity, hash the exact DER-encoded leaf certificate. Configure the issuing CA in
`client_ca_path`; the TLS stack verifies the certificate chain before Srotara evaluates the
fingerprint. Use separate trust roots for data and administration clients where possible.

`reader` can get documents and query. `writer` adds put/delete/bulk ingestion. `admin` adds catalog,
maintenance, diagnostics, and shutdown. The administration API is not registered on the data
listener; shutdown additionally checks the listener plane in the handler.

## TLS and listener policy

- Certificates must have the DNS/IP SAN used by the client.
- Private keys must be readable only by the Srotara service identity.
- Production reflection is rejected.
- Standard gRPC health is anonymous by design. Restrict it at the network layer.
- Development plaintext is loopback-only and emits no authority to bind remotely.
- TLS/authentication errors are intentionally generic and never echo credentials or paths.

## Quotas and request bounds

Per-principal RPC admission is combined with per-connection concurrency, global query-batch
parallelism, maximum batch items, per-item timeout, response-channel bounds, maximum protobuf
messages, and bulk-stream item/byte limits. Raising one limit does not disable the others.

Use different principals for independent applications. This makes quota isolation and audit events
meaningful and prevents one token from becoming a fleet-wide failure domain.

## Audit events and secrets

JSON logs record authentication/authorization failures, quota denials, administrative actions,
request IDs, principal IDs, tenant IDs, and safe reason codes. Successful per-request identity
events are available at debug level to avoid imposing an info-log write on the data hot path. Logs do not contain clear
tokens, certificate bytes, private keys, documents, mmap offsets, or data-directory paths.

Treat logs as security data: transport them over authenticated TLS, bound local buffering, rotate
them, and restrict reader access. V1 logs to standard output/error so the process supervisor owns
retention and export.
