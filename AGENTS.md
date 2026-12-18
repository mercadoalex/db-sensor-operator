# AGENTS.md

Lactifluus is a Kubernetes operator (Go, Kubebuilder, Helm). Its `DatabaseSensor` resource runs Debezium CDC on top of the official Debezium Operator, derives metrics, and sends alerts. See `README.md` for the full picture and `docs/TESTING.md` for how to test without a cluster.

## Commands

All from the repo root. The Go version comes from `go.mod`; CI pins the patch version in `.github/workflows/supply-chain.yml`.

| Task | Command |
|---|---|
| Regenerate CRD and RBAC | `make manifests` |
| Regenerate DeepCopy code | `make generate` |
| Unit and envtest tests | `make test` (downloads envtest binaries; no cluster or Docker) |
| Lint | `make lint` (`make lint-fix` fixes what it can) |
| End-to-end on kind | `make test-e2e` (needs Docker and kind; creates and removes its own cluster) |
| Run the controller from your host | `make run` |
| Install with Helm on the cluster in your kubeconfig | `make helm-deploy IMG=<image>` |

After editing `api/v1/*_types.go` or kubebuilder markers, run `make manifests generate`. Run `make lint test` before every PR.

## Layout

- `cmd/main.go`: manager entry. `cmd/inspector/`: the read-only database inspector that runs as a Job.
- `api/v1/`: the `DatabaseSensor` types.
- `internal/controller/`: reconcilers. `internal/inspection/` and `internal/snapshot/`: inspection facts, slot and backfill diagnosis.
- `internal/health/`, `metrics/`, `sink/`, `events/`, `neutral/`, `deployer/`, `dashboard/`, `httpauth/`: health phase, metrics, alert sinks, event parsing, neutral events, child resources, dashboard, HTTP auth.
- `charts/db-sensor-operator/`: Helm chart. `config/`: kustomize manifests. `bench/`: kind benchmark and experiments. `test/e2e/`: e2e suite.
- `docs/adr/`: decisions. Read the matching ADR before changing snapshot, status, transport or heartbeat behavior.

## Code rules

- Follow `.golangci.yml`. `make lint` must report 0 issues. `lll` and `goconst` are on, so keep lines short and name repeated strings.
- Keep diagnosis logic as pure functions (see `snapshot.DiagnoseSlot`) with a table-driven test beside it.
- A status condition message must not hold a value that changes on every probe (bytes, lag). Put those in status fields.
- Reconcile must be idempotent. Re-fetch an object before updating it, and set owner references (`SetControllerReference`) on child resources.
- Report health with `metav1.Condition` (see `docs/adr/ADR-011-hybrid-status-design.md`), and use `metav1.Time` for times.
- Log messages start with a capital letter, have no final period, name the object type and use key-value pairs: `log.Info("Started database inspection", "job", name)`.
- Every behavior change needs a test. Unit tests use testify; controller tests use envtest.

## Do not

- Do not edit generated files: `config/crd/bases/*`, `config/rbac/role.yaml`, `api/v1/zz_generated.deepcopy.go`, `PROJECT`. Change the source and run `make manifests generate`.
- `charts/db-sensor-operator/templates/crd/databasesensors.sensor.io.yaml` is a hand-synced copy of the CRD. After `make manifests`, copy the same change in. It differs only by the `{{- if .Values.crd.enabled }}` wrapper.
- Do not remove `// +kubebuilder:scaffold:*` comments or move scaffold files.
- Do not commit secrets, tokens or real database hosts. CI runs gitleaks on history and files.
- Do not run `make test-e2e` against a real cluster. It expects an isolated kind cluster.
- Do not add a dependency without checking its license against `.github/license-allowlist.txt`. CI also runs `govulncheck`.

## Pull requests

- Branch from `main` (for example `feat/short-name`). Never push to `main`.
- Commit subjects follow `type: summary`. Types in the history: `feat`, `fix`, `test`, `docs`, `ci`, `chore(deps)`.
- Sign every commit (`git commit -s`). CI checks the DCO trailer with `scripts/check-dco.sh`.
- In the PR, say what changed, how you checked it, and what you did not run (for example envtest or kind).
- CI runs lint, tests, e2e, DCO, license scan, govulncheck and gitleaks. All must pass.
