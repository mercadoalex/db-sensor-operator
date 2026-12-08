# HTTP endpoint security

The operator's HTTP server (`--operator-http-bind-address`, default `:8080`) exposes `/cdc`
(event ingestion), `/dashboard` and `/api/events`. These are **closed by default**: until
authentication is configured they answer `503` with a message naming the flag to set.
`/metrics`, `/healthz` and `/readyz` stay open; restrict them with a NetworkPolicy.

## Flags

| Flag | Effect |
|---|---|
| `--cdc-webhook-secret-file=PATH` | `/cdc` requires a valid [Standard Webhooks](https://www.standardwebhooks.com) signature (`webhook-id`, `webhook-timestamp`, `webhook-signature`). 5-minute timestamp tolerance, replayed ids are acknowledged without reprocessing, bodies over 1 MiB get `413`. |
| `--cdc-signing-secret-name=NAME` | Secret (key `secret`, in each sensor's namespace) injected into the DebeziumServer so it signs its requests. Defaults to `lactifluus-cdc-signing` when the flag above is set. |
| `--dashboard-token-file=PATH` | `/dashboard` and `/api/events` require `Authorization: Bearer <token>` or HTTP Basic with the token as password. Minimum 24 characters. Use TLS in front of it: Basic and Bearer credentials are sent in clear over plain HTTP. |
| `--allow-unauthenticated-http` | Opt out of the above. Demo clusters only. |
| `--webhook-allow-private-networks` | Let the webhook sink target private or loopback addresses. |
| `--webhook-allow-insecure-http` | Let the webhook sink use `http://`. |

The signing secret is the standard-webhooks secret: 24 to 64 random bytes, base64 encoded,
optionally prefixed `whsec_`.

## Webhook sink URL policy

Sink webhook URLs must be `https`. Link-local and cloud-metadata addresses (for example
`169.254.169.254`) are always refused. Private and loopback addresses are refused unless
`--webhook-allow-private-networks` is set. The address is checked again when the connection is
made (so DNS rebinding does not bypass it), redirects are not followed, and proxy environment
variables are ignored. A rejected URL disables that sink and logs the reason; it does not fail
the sensor.

## Not verified / not addressed

- The `authentication.type=standard-webhooks` settings written into the DebeziumServer follow the
  Debezium HTTP sink documentation but have not been tested against a real Debezium Operator.
- The controller envtest suite could not be run where this change was written (no envtest binaries).
- Database `sslmode` still defaults to `prefer`.
- The ClusterRole still allows reading Secrets cluster-wide.
