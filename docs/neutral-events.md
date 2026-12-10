# Neutral titanops events (F2.3)

The operator can describe a fired alert as a neutral titanops event
([titanops-events](https://github.com/mercadoalex/titanops/tree/main/shared/titanops-events)
v0.2.0, schema version 1, CloudEvents JSON). The code lives in `internal/neutral`. It is
named that way because `internal/events` is the Debezium CDC package.

## Status

| Part | Status |
|---|---|
| Mapping `sink.Alert` to the event (pure functions, golden files, `events.Check` on every event) | 🟡 built (code and tests, not run end to end) |
| Emitters: disabled (Nop), dryrun (log line or file), http (bearer token file) | 🟡 built (unit tests with httptest) |
| Wiring into the reconciler and `cmd/main.go` | 🟡 built (compiles; the envtest suite does not start in the sandbox, so the reconciler path was not exercised by tests) |
| Receiving the events: gateway ingest endpoint (F3) and channel authentication (F3.8) | ⚪ planned |
| Phase transition event `db_sensor_operator.health.phase_changed` | ⚪ planned |

Nothing is wired end to end until F3. Every event the operator emits has
`trust_level: unauthenticated`. The default mode is `disabled`: no event is built, no
goroutine runs and no network call is made.

## Configuration (environment only)

| Variable | Meaning |
|---|---|
| `TITANOPS_EVENTS_MODE` | `disabled` (default), `dryrun` or `http`. Any other value stops the operator at startup. |
| `TITANOPS_EVENTS_URL` | `http` mode. `https://`, or `http://` only for a loopback host. No credentials in the URL. |
| `TITANOPS_EVENTS_TOKEN_FILE` | `http` mode. File with the bearer token (max 4 KiB, trimmed, no control or space characters). Read on every send, so rotation works. Without a readable, non-empty token nothing is sent. |
| `TITANOPS_EVENTS_FILE` | `dryrun` mode, optional. Append one CloudEvents JSON line per event to this file (mode 0600). Default is stderr. |

HTTP sending: `POST` with `Content-Type: application/cloudevents+json` and
`Authorization: Bearer <token>`, 5 second timeout, redirects are not followed, the
response body is read up to 4 KiB and discarded, a non-2xx answer is an error. The token
and the URL never appear in logs or errors.

Emission never blocks or fails a reconcile: events go through a bounded queue (64) and
are dropped when it is full. The sink keeps counters (queued, sent, refused, overflow,
send errors) in `neutral.Sink.Stats()`; they are not exported as Prometheus metrics yet.

## Event types

| Type | When |
|---|---|
| `db_sensor_operator.alert.fired` | A HighLag or NoEvents alert fires for a DatabaseSensor. |

Subject: `namespace`, `resource_kind: DatabaseSensor`, `resource_name` (the sensor). An
identifier that is not a valid DNS name is dropped. If no subject field is left, the event
is not emitted. The sensor identity reaches the sink through the context, so the webhook
JSON body is unchanged.

## Severity mapping

| `sink.Alert.Severity` | Event severity |
|---|---|
| `warning` | `medium` |
| `critical` | `high` |
| anything else | conversion fails, no event |

## Evidence (kind `alert`)

| Key | Value |
|---|---|
| `alert_name` | Alert name, control and format characters removed, at most 128 bytes |
| `value_seconds` | Current value (lag, or time since the last event) in seconds |
| `threshold_seconds` | Threshold that was crossed, in seconds |
| `db_host` | Database host, only when it has just letters, digits, `.`, `-` and `:`; otherwise left out |

Limits: summary 1024 bytes, attribute values 512 bytes, 16 attributes and 16 evidence
items, cut at a UTF-8 boundary. Every event passes `events.Check` (including the secret
screen) before it is queued and again before it is sent. If the screen rejects it, the
event is dropped (fail closed), only the field and violation code are logged, and a
counter is raised. A defensive check also refuses `trust_level: internal`.

## Operational notes

- **Observability.** Drops (full queue), refusals (mapper or gate) and send errors are
  counted in memory and logged (field and code only, never a value). The counters are not
  exported as Prometheus metrics in this version, so the operator log is the only signal.
- **Repeated events.** An alert is emitted on every reconcile (about every 30s) while its
  condition holds, like the webhook and Datadog sinks. A persistent alert therefore produces
  one event per cycle, each with a new event id. The receiver must deduplicate; the operator
  does not.
- **Dry-run is for evaluation only.** Events include the sensor name and `db_host`. They go
  to stderr (the operator log) or to a file opened in append mode with 0600 permissions that
  the operator never rotates or size-limits. Do not leave dry-run on in production.
