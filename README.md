# wallet-service

A **digital wallet microservice** in C# on .NET 10: customer wallets, top-ups from mobile money, transfers between wallets, and holds for withdrawals, on a **double-entry ledger**. Top-ups arrive from **Kafka**, and every money movement is published back to Kafka through a transactional outbox.

It is built around the three things a wallet must never get wrong: **money is never created or lost**, **a retried request never moves money twice**, and **concurrent requests never overdraw a wallet or deadlock**.

## Flow

```mermaid
flowchart LR
    MM[(Kafka<br/>mobile-money.collections)] --> C[Kafka consumer]
    API[REST API<br/>Idempotency-Key] --> O[WalletOperations]
    C --> O
    O -->|lock wallets in id order,<br/>one transaction| DB[(PostgreSQL<br/>wallets, holds, transactions,<br/>ledger entries, outbox)]
    C -->|unknown wallet, wrong currency| DLT[(mobile-money.collections.DLT)]
    D[OutboxDispatcher] --> DB
    D --> WT[(Kafka<br/>wallet.transactions)]
```

## Operations

| Operation | Endpoint or topic | Ledger lines (sum to zero) |
|---|---|---|
| Open a wallet | `POST /wallets` | none |
| Top-up from mobile money | `mobile-money.collections` | `external:<provider>:<currency>` −amount, `wallet:<id>` +amount |
| Transfer | `POST /transfers` | source wallet −amount, destination wallet +amount |
| Hold for a withdrawal | `POST /wallets/{id}/holds` | none: the money is reserved, not moved (Available falls, Balance does not) |
| Capture a hold (payout succeeded) | `POST /holds/{id}/capture` | wallet −amount, `external:payouts:<currency>` +amount |
| Release a hold (payout failed) | `POST /holds/{id}/release` | none: the money becomes available again |
| Wallet and history | `GET /wallets/{id}`, `GET /wallets/{id}/entries` | |
| Ledger integrity check | `GET /ledger/check` | every transaction sums to zero; every wallet balance equals the sum of its lines |

Amounts are **minor units** (kobo, cents) stored as 64-bit integers, so there is no rounding anywhere. `Available = Balance − Held`, and no operation can take Available below zero.

## Idempotency

Every money movement carries a key: the client's `Idempotency-Key` header for API calls, `topup:<provider>:<transaction id>` for Kafka top-ups, and `hold:<id>:capture` or `hold:<id>:release` for hold settlement.

- The key is unique in `wallet_transactions`, together with a SHA-256 hash of the request.
- A replay returns the original transaction (`200` with `duplicate: true`); the same key with a different request is a `409`.
- The key is checked before the locks, checked again after them (the first request may have finished while the second waited), and finally guarded by the unique index across replicas.
- Only successful operations are recorded, so a request declined for insufficient funds can be retried with the same key.

## Concurrency control

| Race | Protection |
|---|---|
| Two payments from one wallet at the same moment | **Row locks.** Each operation runs in a transaction that takes `SELECT ... FOR UPDATE` on every wallet it touches, so operations on a wallet run one at a time, across every replica. The balance check and the debit happen under the lock, so a wallet cannot be overdrawn. |
| A transfer A→B while another runs B→A | **Global lock order.** Wallets are always locked in id order, whatever the direction of the payment. Locking the source first would let one transfer hold A and wait for B while the other holds B and waits for A: a deadlock. With one order, no cycle of waits can form. |
| The same request retried, or the same top-up redelivered | Idempotency key, checked under the lock and unique in the database. |
| A write slipping past the locks (a bug, a manual change) | The wallet's `Version` is an EF Core concurrency token: a stale update fails instead of overwriting. |

On SQLite (tests) `WalletLocks` falls back to in-process locks per wallet, taken in the same order. The tests run 40 opposite transfers between two wallets at once (all complete, the total is conserved, the ledger balances) and 12 parallel spends of 5,000 from a wallet holding 50,000 (exactly 10 succeed, the balance ends at 0).

## Kafka

| Topic | Direction | Key | Events |
|---|---|---|---|
| `mobile-money.collections` | consumed | wallet id | confirmed collections: provider, transaction id, wallet id, amount, currency |
| `wallet.transactions` | produced (outbox) | wallet id | `WalletTopUp`, `WalletTransfer`, `WalletHoldPlaced`, `WalletHoldCaptured`, `WalletHoldReleased`, one per wallet touched, with the new balance, held and available amounts |
| `mobile-money.collections.DLT` | produced on failure | as received | unknown wallets, currency mismatches, frozen wallets, malformed messages |

One event per wallet, keyed by wallet id, means each wallet's events reach consumers in order. Outbox rows are written in the same transaction as the money movement, so an event is never lost or published for a movement that rolled back. The shared Kafka layer (`Infrastructure/Kafka.cs`) handles commit after processing, retries with back-off, dead-lettering, `traceparent` propagation and SASL settings for managed Kafka.

## Observability

| Signal | How |
|---|---|
| Traces | OpenTelemetry, exported over OTLP to the collector and on to Jaeger. ASP.NET Core, HttpClient, EF Core and Kafka produce/consume spans; the W3C trace context is written to Kafka message headers and read back by consumers, so one trace follows a message across services. |
| Metrics | System.Diagnostics.Metrics meters exported over OTLP: ASP.NET Core, runtime and the business counters listed above, available in Prometheus through the collector. |
| Logs | Structured JSON console logs with trace and span ids (scopes included). |
| Health | `/health/live` and `/health/ready` (database and Kafka checks), used by the Kubernetes probes. |
| Application Insights | Set `APPLICATIONINSIGHTS_CONNECTION_STRING` and traces, metrics and logs are also exported to Azure Monitor. |
| Dashboards and alerts | Grafana dashboard and Prometheus SLO burn-rate alerts (see SLOs, alerting and on-call). |

## Azure

The service runs on Kafka by default and on **Azure Service Bus** when configured: the same handlers, outbox and idempotency rules, a different broker. `deploy/azure` holds the **Terraform** for a full Azure environment.

| Piece | Azure resource | Notes |
|---|---|---|
| Messaging | Azure Service Bus (Standard) topics and subscriptions | Duplicate detection on every topic (MessageId = event id, so an outbox re-publish is dropped); subscriptions dead-letter after 5 deliveries |
| Compute | AKS with workload identity, zone-spread autoscaling node pool | The pod signs in to Service Bus with a managed identity; local auth is disabled, so there are no connection strings to leak |
| Database | Azure Database for PostgreSQL Flexible Server 16 | Private access only, 14-day backups |
| Telemetry | Application Insights (workspace-based) on Log Analytics | Traces, metrics and logs exported through the Azure Monitor OpenTelemetry exporter |

How the transport switch works (`src/WalletService.Api/Infrastructure/ServiceBus.cs`):
- `ServiceBus:FullyQualifiedNamespace` (Azure, managed identity through `DefaultAzureCredential`) or `ServiceBus:ConnectionString` (local emulator) turns Service Bus on; with neither set, Kafka stays in charge.
- Publishing: `ServiceBusEventProducer` sets MessageId to the event id and the partition key to the aggregate id, so one aggregate's messages stay in order.
- Consuming: peek-lock with explicit settlement. A handled message is completed; an unreadable or invalid one is dead-lettered at once with the reason; a transient failure (database down, timeout) is abandoned, so Service Bus redelivers it and dead-letters it after `MaxDeliveryCount`.
- Tests cover each settlement outcome and the switch itself (`ServiceBusTransportTests`).

Deploy:

```bash
cd deploy/azure
terraform init
terraform apply -var subscription_id=<id> -var postgres_password=<secret>
# then: annotate deploy/azure/service-account.yaml with the workload_identity_client_id output and set
# ServiceBus__FullyQualifiedNamespace and APPLICATIONINSIGHTS_CONNECTION_STRING on the deployment
```

## SLOs, alerting and on-call

| SLO | Target | Alert |
|---|---|---|
| Availability | 99.9% of requests succeed (non-5xx) over 30 days | `ErrorBudgetFastBurn` pages when the error budget burns 14.4x too fast over 1 hour and 5 minutes; `ErrorBudgetSlowBurn` opens a ticket at 6x over 6 hours and 30 minutes |
| Latency | 95% of requests within 500 ms | `LatencyP95High` after 10 minutes above |

- Rules: `deploy/observability/alerts.yml` (multi-window burn-rate alerts, as in the Google SRE workbook), loaded by Prometheus in Docker Compose.
- Dashboard: **Grafana** at http://localhost:3000 after `docker compose up`, provisioned from `deploy/observability/grafana` (request rate, 5xx ratio against the budget, p95 latency by route, business events).
- Runbook: [`docs/runbook.md`](docs/runbook.md) gives the first steps for each alert, how to find a failing request's trace, how to roll back and how to replay dead-lettered messages safely.

## Production readiness

- **Graceful shutdown:** in-flight requests and messages finish before the process stops; consumers commit and leave the group cleanly.
- **Containers:** multi-stage Dockerfile, non-root user, read-only root filesystem, all Linux capabilities dropped.
- **Kubernetes:** Deployment with liveness and readiness probes, resource requests and limits, a PodDisruptionBudget, and a HorizontalPodAutoscaler (`deploy/k8s`).
- **Configuration:** everything environment-specific comes from environment variables or a Secret; nothing sensitive is committed.
- **Database migrations:** EF Core model with explicit precision, unique indexes and concurrency tokens.
- **Infrastructure as code:** Terraform for Azure in `deploy/azure`, checked with `terraform fmt` and `terraform validate` in CI.
- **CI:** build and test on every push and pull request, Docker image build, CodeQL code scanning, and Dependabot for dependency, Action and base-image updates.
- **Repository hygiene:** `SECURITY.md`, `CHANGELOG.md`, `Makefile`, `.editorconfig`, `.dockerignore`, MIT licence.

## Run it

```bash
make up        # or: docker compose up --build
```

| Service | Address |
|---|---|
| This service | http://localhost:8080 (OpenAPI at `/openapi/v1.json`) |
| Kafka (from the host) | localhost:9094 |
| Kafka UI | http://localhost:8090 |
| Jaeger (traces) | http://localhost:16686 |
| Prometheus (metrics) | http://localhost:9090 |

Compose also starts PostgreSQL where the service needs it, creates the Kafka topics with 6 partitions each, and runs an OpenTelemetry collector.

```bash
dotnet test
```
## Tests

- **Domain:** debits beyond Available refused, holds reduce Available, capture and release once each, frozen wallets, currency codes.
- **API and Kafka** (`WebApplicationFactory`, SQLite): top-ups credited once when redelivered; unknown wallets and wrong currencies dead-lettered; idempotent transfers (replay, 409 on a reused key, 400 without a key, 422, 404); holds blocking spending, then captured with the ledger balanced; outbox events keyed by wallet; health checks.
- **Concurrency:** 40 opposite transfers at once with no deadlock and no money lost; 12 parallel spends never overdraw.

## Project layout

```
src/WalletService.Domain   Wallet and Hold with their rules (no dependencies)
src/WalletService.Api      endpoints, WalletOperations, wallet locks, double-entry ledger, Kafka, outbox, metrics, health
tests/WalletService.Tests  xUnit tests
deploy/k8s                 Deployment, Service, HorizontalPodAutoscaler, PodDisruptionBudget
deploy/observability       OpenTelemetry Collector and Prometheus config
.github/workflows          build, test with coverage, Docker build, CodeQL
```

## Licence

MIT
