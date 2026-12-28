# saga-go

[![CI](https://github.com/mat-sik/saga-go/actions/workflows/ci.yaml/badge.svg)](https://github.com/mat-sik/saga-go/actions)
[![License](https://img.shields.io/github/license/mat-sik/saga-go)](https://github.com/mat-sik/saga-go/blob/main/LICENSE)

An event-driven system implementing a **choreography-based Saga** for distributed transaction processing. 
OpenTelemetry tracing runs through the full saga flow, and the system can be deployed via Docker Compose or 
Kubernetes (Helm charts, PostgreSQL and Kafka operators).

## Table of Contents

- [Overview](#overview)
- [Tech Stack](#tech-stack)
- [Architecture](#architecture)
    - [tx-producer](#tx-producer)
    - [tx-consumer](#tx-consumer)
    - [tx-validator](#tx-validator)
    - [mail-sender](#mail-sender)
- [Saga Flow](#saga-flow)
- [Library Packages](#library-packages)
- [Observability](#observability)
- [Testing](#testing)
- [Configuration](#configuration)
- [Deployment](#deployment)
    - [Docker Compose](#docker-compose)
    - [Kubernetes](#kubernetes)
- [License](#license)

## Overview

The system registers and validates financial transactions, aggregated per player, date, and currency. When
an aggregate exceeds a configured limit, an alarm is raised and an email is sent; if the triggering transaction
is later compensated, the alarm is cleared and a follow-up email is sent. Unsuccessful validation triggers the
saga's compensating flow, unwinding the transaction.

## Tech Stack

- Language: Go
- Messaging: Apache Kafka (via franz-go)
- Database: PostgreSQL
- Tracing: OpenTelemetry
- Testing: TestContainers
- Deployment: Docker Compose, or Kubernetes with Helm

## Architecture

The system is composed of four components. Each component follows **hexagonal (ports and adapters)
architecture**: its domain layer (`internal/domain/`) holds the core saga/aggregation logic fully decoupled
from any framework or infrastructure concern, and is driven and served entirely through ports implemented by
adapters (`internal/adapters/kafka`, `.../postgres`, `.../mail`, `.../static`) for Kafka, Postgres, e-mail, and
static (hardcoded) config.

```mermaid
flowchart LR
    P[tx-producer] -->|register commands| T[[transactions topic]]
    T -->|register / unregister commands| C[tx-consumer]
    T -->|register commands| V[tx-validator]
    V -->|unregister command on validation unsuccessful| T
    C -->|raise alarm / clear alarm commands| A[[alarms topic]]
    A --> M[mail-sender]
```

### tx-producer

Component that is responsible for generating a configurable stream of commands triggering transaction
registration.

### tx-consumer

Component that is responsible for processing transactions. It aggregates transactions by player, date and
currency. Stores log records of each transaction. Raises or clears alarm by publishing alarm commands to the
alarms topic when the aggregated value limit is exceeded. On a compensating transaction, the value of the
transaction is subtracted from the aggregate. If an alarm-raising command has been published, an alarm-clearing
command will be published. Uses the `saga` consumer.

### tx-validator

Component that consumes the same registration transactions as tx-consumer and validates them. When validation
is unsuccessful, an unregister command is issued, which acts as the compensating transaction that starts the
compensation flow of the saga. Uses the `idempotent` consumer.

### mail-sender

Component that sends e-mails for alarm commands. If some transaction caused the aggregated value limit to be
exceeded, an e-mail describing the limit exceeding will be sent. If later the same transaction is compensated,
an e-mail regarding clearing the alarm will be sent. Uses the `saga` consumer.

Both the `register`/`unregister` commands and the `raise`/`clear` alarm commands share a single topic each
(transactions, alarms), and every topic has a corresponding DLQ topic.

## Saga Flow

1. `tx-producer` emits a registration command.
2. `tx-consumer` aggregates the transaction and evaluates the limit; `tx-validator` independently validates it.
3. If validation is unsuccessful, `tx-validator` emits an `unregister` (compensating) command, which `tx-consumer`
   subtracts from the aggregate - the saga compensates itself without manual intervention.
4. If an aggregate crosses its limit, `tx-consumer` publishes an alarm command; `mail-sender` sends the
   corresponding email. Clearing follows the same path in reverse.

## Library Packages

Three standalone packages. Only `kgoconsumer` is Kafka-specific; `idempotent` and `saga` are transport-agnostic (generic
over the message type) and don't depend on `kgoconsumer` at all - in the example app they're wired to
it by passing a `kgoconsumer.RecordConsumer` function that delegates into an `idempotent.Consumer` or
`saga.Consumer`, but either could just as easily wrap a different message source.

- **`kgoconsumer`** - a Kafka consumer built on [franz-go](https://github.com/twmb/franz-go). Polls records and
  retries a record on transient errors (`ErrTransient`) with backoff for a configurable duration; any other
  error is treated as permanent and the record is published to a DLQ topic straight away. Handles partition
  rebalances gracefully - in-flight processing is cancelled when a rebalance blocks, and a cancelled batch is
  correctly refetched afterward rather than lost or reprocessed out of order.
- **`idempotent`** - a generic idempotent consumer (`Consumer[T]`). Before running its consumer functions on a
  message, it asks a `PortOut` whether that message was already handled; if not, it runs them and then marks
  the message as handled. Has no Kafka dependency - `T` and the `PortOut` implementation are supplied by the
  caller.
- **`saga`** - a generic saga consumer (`Consumer[T, CT]`) built around the same already-handled check as
  `idempotent`, plus one more: for a compensating command it looks up whether the transaction it targets has
  already been compensated, so a compensating command that arrives before the original transaction is still
  handled correctly instead of being silently missed. Runs a configurable list of `Action[T, CT]`s (each with
  `Execute` and `Compensate`) against the resolved transaction or compensating transaction.

## Observability

Each component is instrumented with OpenTelemetry, so a single transaction can be traced end-to-end - from
initial registration in `tx-producer`, through aggregation and validation, to any resulting alarm email.

### OTel Instrumentation

Traces, metrics, and logs are all exported via **OTLP over gRPC** to an OTel collector (`otel-lgtm` in Docker
Compose / `lgtm` in Kubernetes) - see `examples/internal/otel/otelinit`, which registers an
`otlptracegrpc`/`otlpmetricgrpc`/`otlploggrpc` exporter per signal against a single gRPC connection, using
`AlwaysSample` and a batch span processor.

Trace context propagates across process and Kafka boundaries using the W3C `TraceContext` and `Baggage`
propagators (`propagation.NewCompositeTextMapPropagator`). Kafka producing/consuming is instrumented via
franz-go's [`kotel`](https://github.com/twmb/franz-go/tree/master/plugin/kotel) plugin (`kgoconsumer/kotelinit.go`),
which automatically injects the trace context into Kafka record headers on produce and extracts it on consume.
`kgoconsumer` then starts a `kafka.consume.record` span per record, parented to that extracted context. The
practical effect: a trace started in `tx-producer` continues unbroken as the command crosses the `transactions`
topic into `tx-consumer`/`tx-validator`, and again as an alarm command crosses the `alarms` topic into
`mail-sender` - so the whole saga flow for one transaction shows up as a single trace.

![OTel trace](figures/otel-trace.png)

![grafana service graph](figures/grafana-service-graph.png)

## Testing

- **Unit tests** cover the pure logic in `kgoconsumer` - `TestBackoff_*` for the retry/backoff calculator,
  `TestProcessedEpochOffsetsTracker*` for offset-commit bookkeeping, and `TestCancelProcessingStore_*` for the
  rebalance-cancellation state machine. Run them with `go test ./...` inside each module (`kgoconsumer`,
  `idempotent`, `saga`, `examples`).

- **Integration tests** for `kgoconsumer` (`kgoconsumer/test/`) spin up a real
  Kafka broker with [testcontainers-go](https://github.com/testcontainers/testcontainers-go)
  (`confluentinc/confluent-local`) in `TestMain`, then produce and consume against it with `franz-go` directly.
  They exercise:
    - `TestConsumption` - records are actually processed end-to-end through the consumer.
    - `TestRebalance` / `TestRebalance_CancelledBatchIsRefetchedWithoutRevoke` - verify that `kgoconsumer` handles
      Kafka partition rebalances gracefully: in-flight processing is cancelled when a rebalance blocks, and a
      cancelled batch is correctly refetched afterward rather than lost or reprocessed out of order.

  Each test creates its own uniquely named topic and consumer group (cleaned up via `t.Cleanup`), so tests can
  run in parallel against the same shared Kafka container.

## Configuration

Each component is configured entirely through environment variables (see `examples/internal/config/`); the
Docker Compose file sets all of them for local use.

### tx-producer

| Variable                                      | Description                                                               |
|-----------------------------------------------|---------------------------------------------------------------------------|
| `TX_PRODUCER_OTEL_COLLECTOR_HOST`             | OTel collector address                                                    |
| `TX_PRODUCER_OTEL_SERVICE_NAME`               | Service name reported to tracing (default `tx-producer`)                  |
| `TX_PRODUCER_PYROSCOPE_URL`                   | Pyroscope URL for profiles (disabled if empty)                            |
| `TX_PRODUCER_KAFKA_SEEDS`                     | Kafka seed brokers                                                        |
| `TX_PRODUCER_KAFKA_TRANSACTIONS_TOPIC`        | Topic to publish registration commands to                                 |
| `TX_PRODUCER_PRODUCE_AMOUNT`                  | Number of commands to generate                                            |
| `TX_PRODUCER_PRODUCE_POISON_PILL_AMOUNT`      | Number of intentionally unprocessable ("poison pill") commands to include |
| `TX_PRODUCER_PRODUCE_RATE`                    | Commands produced per second                                              |
| `TX_PRODUCER_GENERATOR_CURRENCIES`            | Comma-separated currencies to generate transactions in                    |
| `TX_PRODUCER_GENERATOR_PLAYER_ID_AMOUNT`      | Number of distinct player IDs to generate                                 |
| `TX_PRODUCER_GENERATOR_TRANSACTION_ID_AMOUNT` | Number of distinct transaction IDs to generate                            |
| `TX_PRODUCER_GENERATOR_DAYS_AMOUNT`           | Number of distinct days to spread transactions across                     |
| `TX_PRODUCER_GENERATOR_MAX_VALUE`             | Maximum transaction value to generate                                     |

### tx-consumer

| Variable                                              | Description                                              |
|-------------------------------------------------------|----------------------------------------------------------|
| `TX_CONSUMER_OTEL_COLLECTOR_HOST`                     | OTel collector address                                   |
| `TX_CONSUMER_OTEL_SERVICE_NAME`                       | Service name reported to tracing (default `tx-consumer`) |
| `TX_CONSUMER_PYROSCOPE_URL`                           | Pyroscope URL for profiles (disabled if empty)           |
| `TX_CONSUMER_DATABASE_URL`                            | Postgres connection string                               |
| `TX_CONSUMER_KAFKA_SEEDS`                             | Kafka seed brokers                                       |
| `TX_CONSUMER_KAFKA_TRANSACTIONS_TOPIC`                | Transactions topic to consume                            |
| `TX_CONSUMER_KAFKA_TRANSACTIONS_DLQ_TOPIC`            | DLQ topic for unprocessable transaction records          |
| `TX_CONSUMER_KAFKA_TRANSACTIONS_TOPIC_CONSUMER_GROUP` | Consumer group ID                                        |
| `TX_CONSUMER_KAFKA_ALARM_TOPIC`                       | Topic to publish raise/clear alarm commands to           |
| `TX_CONSUMER_KAFKA_CONSUMER_COUNT`                    | Number of concurrent consumer instances                  |
| `TX_CONSUMER_ALARM_VALUE`                             | Aggregate value limit that triggers an alarm             |

### tx-validator

| Variable                                               | Description                                                                  |
|--------------------------------------------------------|------------------------------------------------------------------------------|
| `TX_VALIDATOR_OTEL_COLLECTOR_HOST`                     | OTel collector address                                                       |
| `TX_VALIDATOR_OTEL_SERVICE_NAME`                       | Service name reported to tracing (default `tx-validator`)                    |
| `TX_VALIDATOR_PYROSCOPE_URL`                           | Pyroscope URL for profiles (disabled if empty)                               |
| `TX_VALIDATOR_DATABASE_URL`                            | Postgres connection string                                                   |
| `TX_VALIDATOR_KAFKA_SEEDS`                             | Kafka seed brokers                                                           |
| `TX_VALIDATOR_KAFKA_TRANSACTIONS_TOPIC`                | Transactions topic to consume                                                |
| `TX_VALIDATOR_KAFKA_TRANSACTIONS_DLQ_TOPIC`            | DLQ topic for unprocessable transaction records                              |
| `TX_VALIDATOR_KAFKA_TRANSACTIONS_TOPIC_CONSUMER_GROUP` | Consumer group ID                                                            |
| `TX_VALIDATOR_KAFKA_CONSUMER_COUNT`                    | Number of concurrent consumer instances                                      |
| `TX_VALIDATOR_KAFKA_COMPENSATE_PERCENT`                | Percentage of transactions to intentionally fail validation (and compensate) |

### mail-sender

| Variable                                        | Description                                              |
|-------------------------------------------------|----------------------------------------------------------|
| `MAIL_SENDER_OTEL_COLLECTOR_HOST`               | OTel collector address                                   |
| `MAIL_SENDER_OTEL_SERVICE_NAME`                 | Service name reported to tracing (default `mail-sender`) |
| `MAIL_SENDER_PYROSCOPE_URL`                     | Pyroscope URL for profiles (disabled if empty)           |
| `MAIL_SENDER_DATABASE_URL`                      | Postgres connection string                               |
| `MAIL_SENDER_KAFKA_SEEDS`                       | Kafka seed brokers                                       |
| `MAIL_SENDER_KAFKA_ALARMS_TOPIC`                | Alarms topic to consume                                  |
| `MAIL_SENDER_KAFKA_ALARMS_DLQ_TOPIC`            | DLQ topic for unprocessable alarm records                |
| `MAIL_SENDER_KAFKA_ALARMS_TOPIC_CONSUMER_GROUP` | Consumer group ID                                        |
| `MAIL_SENDER_KAFKA_CONSUMER_COUNT`              | Number of concurrent consumer instances                  |
| `MAIL_SENDER_SMTP_HOST`                         | SMTP host                                                |
| `MAIL_SENDER_SMTP_PORT`                         | SMTP port (default `587`)                                |
| `MAIL_SENDER_SMTP_USERNAME`                     | SMTP username                                            |
| `MAIL_SENDER_SMTP_PASSWORD`                     | SMTP password                                            |
| `MAIL_SENDER_MAIL_FROM`                         | From address for alarm emails                            |
| `MAIL_SENDER_MAIL_TO`                           | To address for alarm emails                              |

## Deployment

### Docker Compose

Compose file: [
`examples/deploy/docker-compose.yaml`](https://github.com/mat-sik/saga-go/blob/main/examples/deploy/docker-compose.yaml).
It expects locally built `tx-producer`, `tx-consumer`, `tx-validator`, and `mail-sender` images (tagged with
the latest `saga/v*` Git tag) plus Kafka, a Postgres instance per component, MailHog, and the Grafana OTel-LGTM stack.

```shell
cd examples
make docker-build          # builds the four component images
cd deploy
docker compose up
```

UIs: Kafka UI on `localhost:8080`, MailHog on `localhost:8025`, Grafana on `localhost:3000`.

### Kubernetes

#### Prerequisites

- kubectl
- minikube
- git
- docker (on macOS, see [Colima on macOS](#colima-on-macos))

#### Setup

**Start minikube**

The whole stack (Argo CD, Kafka, three PostgreSQL clusters, the OTel-LGTM stack, Envoy and the components) needs more
than the default minikube resources. The `saga-go` profile keeps this cluster separate from your other minikube clusters:

```shell
minikube start --driver docker --cpus 6 --memory 11g -p saga-go

kubectl config use-context saga-go
```

**Build and load images**

```shell
cd examples
make docker-build          # builds the four component images
make minikube-load         # loads them into the saga-go minikube profile
cd ..
```

Both use the latest `saga/v*` Git tag as the image version, and the manifests must use the same one. After creating a
new tag, run `make set-image-version` in `examples` and commit the result, because Argo CD only sees committed changes.

**Install Argo CD**

```shell
kubectl create namespace argocd
kubectl apply -n argocd --server-side --force-conflicts \
  -f https://raw.githubusercontent.com/argoproj/argo-cd/stable/manifests/install.yaml

kubectl wait --timeout=5m -n argocd deployment --all --for=condition=Available
```

**Serve the repository to the cluster**

Argo CD reads this repository from your machine at `git://host.minikube.internal/saga-go`. Run this from the
repository root in a separate terminal and keep it running. The directory must be named `saga-go`:

```shell
git daemon --reuseaddr --export-all --base-path="$(dirname "$PWD")" "$PWD"
```

Check that Argo CD can reach it. This prints the commit hash of each branch:

```shell
kubectl exec -n argocd deploy/argocd-repo-server -c argocd-repo-server -- \
  git ls-remote --heads git://host.minikube.internal/saga-go
```

Argo CD only sees committed changes on the branch set in `targetRevision` and `revision`.

**Deploy project**

```shell
kubectl apply -f examples/deploy/k8s/root.yaml

kubectl get applications -n argocd --watch
```

The `root` Application creates the other Applications: the `saga-go` namespace, the CloudNativePG, Strimzi and
Envoy Gateway operators, the `GatewayClass`, and one Application per directory in `examples/deploy/k8s/manifests/saga-go`.
The Applications live in the `argocd` namespace and the project's workloads in `saga-go`.

Everything syncs at once, so some Applications fail until the operators have installed their CRDs. Argo CD retries a
failed sync 5 times over about 2.5 minutes. If an Application is still failed after that, sync it again:

```shell
kubectl patch application -n argocd <name> --type merge \
  -p '{"operation":{"sync":{"syncOptions":["CreateNamespace=true","ServerSideApply=true"]}}}'
```

The components restart until Kafka and their databases are ready. `tx-producer` is a Job with a retry limit, so it can
fail before Kafka is up. If `kubectl get job -n saga-go tx-producer` shows it as failed, run it again:

```shell
kubectl delete job -n saga-go tx-producer
kubectl apply -f examples/deploy/k8s/manifests/saga-go/tx-producer/tx-producer.yaml
```

#### Access Argo CD

```shell
kubectl port-forward -n argocd service/argocd-server 8443:443
```

Open https://localhost:8443 and accept the self-signed certificate. The user is `admin`, and this prints the password:

```shell
kubectl get secret -n argocd argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d; echo
```

Argo CD checks Git every few minutes. To check now, click REFRESH in the UI, or:

```shell
kubectl annotate application -n argocd <name> argocd.argoproj.io/refresh=normal --overwrite
```

`root.yaml` is not watched. After editing it, run `kubectl apply -f examples/deploy/k8s/root.yaml` again.

If an Application is not `Synced` and `Healthy`, `kubectl describe application -n argocd <name>` shows why:

| Problem                               | Likely cause                                                                                  |
|---------------------------------------|-----------------------------------------------------------------------------------------------|
| `Connection refused` for the repo     | `git daemon` is not running                                                                   |
| `repository not exported`             | `git daemon` was not started from the repository root, or the directory is not named `saga-go` |
| `no matches for kind`                 | The operator that installs this type is not ready yet                                         |
| A change is not deployed              | It is not committed, or Argo CD has not checked Git yet                                       |
| A fix is not picked up after a failure | Argo CD is still retrying the old commit: click TERMINATE on the running sync                 |

#### Access UIs

Envoy Gateway exposes the gateway as a `LoadBalancer` Service. Minikube has no cloud load balancer,
so run the tunnel in a separate terminal and keep it running. It gives the Service an external IP
and may ask for `sudo`, because it adds a network route on your machine.

```shell
minikube tunnel -p saga-go
```

The gateway routes by hostname. Point the hostnames at the gateway address in `/etc/hosts`, which
takes the place of DNS records:

```shell
GATEWAY_IP=$(kubectl get gateway -n saga-go envoy -o jsonpath='{.status.addresses[0].value}')

sudo tee -a /etc/hosts <<EOF
# Added by saga-go
# To reach the saga-go UIs through the minikube gateway:
$GATEWAY_IP kafka-ui.saga-go.test mailhog.saga-go.test grafana.saga-go.test
# End of saga-go section
EOF
```

If the gateway is recreated, its address can change: remove the section (see [Cleanup](#cleanup)) and add it
again.

- Kafka UI: http://kafka-ui.saga-go.test
- MailHog UI: http://mailhog.saga-go.test
- Grafana UI: http://grafana.saga-go.test

#### Port-forward services

For debugging, you can bypass the gateway and port-forward a service directly:

```shell
kubectl port-forward -n saga-go service/kafka-ui 8080:8080   # Kafka UI
```

```shell
kubectl port-forward -n saga-go service/mailhog 8025:8025    # MailHog UI
```

```shell
kubectl port-forward -n saga-go service/lgtm 3000:3000       # Grafana UI
```

UIs: Kafka UI on `localhost:8080`, MailHog on `localhost:8025`, Grafana on `localhost:3000`.

#### Cleanup

To pause and keep the state, stop the cluster. Start it again with `minikube start -p saga-go`:

```shell
minikube stop -p saga-go
```

To remove everything:

```shell
minikube delete -p saga-go
sudo sed -i.bak '/^# Added by saga-go$/,/^# End of saga-go section$/d' /etc/hosts
```

#### Colima on macOS

[Colima](https://github.com/abiosoft/colima) is one way to run Docker on macOS. You do not need it if Docker already
runs on your machine, for example through Docker Desktop.

Start it before minikube. Colima runs Docker in a virtual machine, and minikube runs inside it, so the machine needs
more memory than minikube:

```shell
brew install colima docker docker-buildx

colima start --cpu 6 --memory 12 --vm-type vz --vz-rosetta --mount-type virtiofs
```

`--vz-rosetta` runs amd64 images on Apple silicon. Leave it out on an Intel Mac. If Colima is already running with fewer
resources, run `colima stop` first. Check the result with `colima list`.

You can add `--listen=127.0.0.1` to the `git daemon` command, so that only your machine can reach it.

Stop Colima after you stop or delete the minikube cluster. `colima start` brings it back with the same settings:

```shell
colima stop
```

## License

See [LICENSE](https://github.com/mat-sik/saga-go/blob/main/LICENSE).
