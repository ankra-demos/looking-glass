# Datum Cloud Looking Glass

The Datum Cloud Looking Glass gives operators and customers a read-only view
into the Datum Cloud network. Use it to inspect routing state and run
diagnostic queries, such as route lookups and reachability probes, from Datum
Cloud locations.

## License

See [LICENSE](LICENSE).

## API

The alpha API and client contract is in
[docs/api/v1alpha-contract.md](docs/api/v1alpha-contract.md).

The Go types are in [api/v1alpha](api/v1alpha), and `task generate` builds
their CRDs into [config/crd](config/crd). Each kind is registered with Milo
IAM as a project resource in [config/iam](config/iam/protected-resources),
with the contract's roles in [config/iam/roles](config/iam/roles).
Schema and CEL validation reject malformed requests. The session admission
webhook ([internal/admission](internal/admission), manifests in
[config/webhook](config/webhook)) refuses creates that are outside a project,
over the project's create rate, unauthorized for the diagnostic, at a location
that does not offer it, or aimed at a special-use or platform destination.
[config/quota](config/quota) limits each project to 20 sessions. The manager
serves the webhook when `webhook.enabled` is set in its configuration.

The location controller ([internal/location](internal/location)) writes one
`LookingGlassLocation` per location a project can see. A location provider,
set by `locations.provider` in the manager configuration, supplies the
location's name and display data. The default `milo` provider reads the
project's Milo `Location`s and takes the display name from their
`kubernetes.io/display-name` annotation. The `static` provider serves the
locations listed in `locations.static`. Placement names the cell that serves
each location, and the controller reads that cell's capabilities every 30 s
from the backend listed for it in `locations.backends`, over gRPC with mutual
TLS unless the backend is on loopback. A location is unavailable when its
backend is disabled, serves no eligible router there, runs an unsupported API
major, has no cell or backend, or has capabilities older than 5 minutes. The
controller runs when a placement source is configured. With the `milo`
provider on an API server without Milo's `Location` API, it logs an error and
stays off, and the rest of the manager keeps running. It manages only the
objects it created, which carry the
`lookingglass.datumapis.com/managed-by` label. The client certificate for a
backend is re-read on each connection, so rotation needs no restart, but a
new CA does.

The gateway reaches each cell's backend through the internal gRPC API in
[api/lookingglass/backend/v1](api/lookingglass/backend/v1); `task generate`
lints the protobuf source and regenerates its Go code.
[internal/backendtest](internal/backendtest) is the conformance suite every
backend implementation runs. The backend queries routers through the driver
interface in [pkg/driver](pkg/driver), described in
[docs/backend-drivers.md](docs/backend-drivers.md). The router backend, its
configuration, budgets and redaction are described in
[docs/backend.md](docs/backend.md).

## Development

Requirements: Go (the version in `go.mod`), [Task](https://taskfile.dev), and
for the local environment, Docker and [kind](https://kind.sigs.k8s.io).
Task installs the remaining tools (golangci-lint, controller-gen, the envtest
API server, buf and the protobuf Go plugins) into `bin/`.

| Command | What it does |
| --- | --- |
| `task build` | Build `bin/looking-glass` |
| `task test` | Run unit tests and the envtest integration tests |
| `task lint` | Run golangci-lint |
| `task generate` | Tidy modules and regenerate deep copy code and CRDs |
| `task verify` | Fail if `task generate` changes anything |
| `task ci` | Everything CI runs: verify, lint, build and test |
| `task image` | Build the container image |

The `looking-glass` binary has three subcommands:

- `manager` runs the controller manager. Pass `--config` to read a
  configuration file (see [config/dev/manager.yaml](config/dev/manager.yaml)
  and `internal/config` for the fields and defaults). It serves `/healthz` and
  `/readyz` on the health address and Prometheus metrics on the metrics
  address. On SIGTERM it stops its runnables within
  `gracefulShutdownTimeout`.
- `backend` runs the router backend for one cell. `--config` names its
  configuration file ([docs/backend.md](docs/backend.md)). It serves the
  backend API over gRPC, with mutual TLS unless it listens on loopback, and
  Prometheus metrics on its metrics address.
- `fake-backend` serves a fake of the backend API
  (`lookingglass.backend.v1.DiagnosticService`) over plaintext gRPC. It
  validates requests as the contract requires and streams synthetic results
  for the alpha diagnostics. Use `--unreachable` to make routers fail,
  `--ineligible` to omit them, and `--outcome-delay` to slow every router. It
  never probes a network, so it is for local use only.

### Local environment

```sh
task dev:up     # create the looking-glass-dev kind cluster
task dev:run    # run the fake backend (127.0.0.1:9090) and the manager
task dev:down   # delete the cluster
```

`task dev:run` runs both processes on your machine, against the kind cluster,
and Ctrl-C stops both.
