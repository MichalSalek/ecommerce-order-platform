# ecommerce-order-platform

**English** | [Polski](README.pl.md)

> **Work in progress.** Three of the four planned stages are done: the event-driven core (v0.1.0), the Kubernetes deployment (v0.2.0) and observability with a flash-sale limit (v0.3.0). Recorded load experiments come next. The fourth stage brings a GraphQL API, an e-mail queue on RabbitMQ and a web panel.

An event-driven order backend for an online shop, built as three NestJS services that talk through Kafka. A customer places an order, the inventory service reserves stock, the payments service charges the card, and the order ends up confirmed, rejected or cancelled with its stock returned. The interesting part is what happens when things go wrong: a message delivered twice, a service that crashes between two writes, a payment that arrives after the order has timed out, or fifty buyers competing for the last ten units.

I built this as a portfolio project. It is the order side of my [AI shopping assistant demo](https://github.com/MichalSalek/ecommerce-agent-ai), which has a catalogue and a cart but no checkout, and it uses the same product data. Nothing here runs in production; every behaviour described below is backed by a test or a script you can run, locally with Docker Compose or on a local Kubernetes cluster.

| If you want to see...                | Start here                                                                                                                                                           |
| ------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| How the order flow is decided        | [The saga as one pure function](apps/orders/src/saga.ts) and [its tests](apps/orders/src/saga.spec.ts)                                                               |
| How overselling is prevented         | [The reservation](apps/inventory/src/reservations.ts) and [200 orders racing for 10 units](test/inventory-concurrency.int-spec.ts)                                   |
| How events leave and enter a service | [Outbox relay](packages/outbox/src/relay.ts), [inbox](packages/messaging/src/inbox.ts), [consumer with retries and dead letters](packages/messaging/src/consumer.ts) |
| The whole system working             | [End-to-end saga test](test/saga.int-spec.ts) and [the demo script](scripts/demo.ts)                                                                                 |
| The same system on Kubernetes        | [Helm charts](deploy/helm), [Terraform for kind](deploy/terraform/kind) and [the cluster pipeline](.github/workflows/k8s.yml)                                        |

## How an order flows

```mermaid
sequenceDiagram
    participant C as Client
    participant O as orders
    participant I as inventory
    participant P as payments
    C->>O: POST /orders (Idempotency-Key)
    O->>O: order PENDING + OrderPlaced in one transaction
    O-->>I: OrderPlaced (orders.events.v1)
    I->>I: reserve every line or none
    I-->>O: InventoryReserved or InventoryRejected
    I-->>P: InventoryReserved (inventory.events.v1)
    P->>P: charge, idempotent per order
    P-->>O: PaymentSucceeded or PaymentFailed (payments.events.v1)
    O->>O: CONFIRMED, or CANCELLED + OrderCancelled
    O-->>I: OrderCancelled: give the stock back
    O-->>P: OrderCancelled: refund a late charge
```

Each service owns its PostgreSQL database and reaches the others only through events. Every event is keyed by the order id, so the events of one order keep their order within a topic.

```mermaid
flowchart LR
    subgraph orders
      OA[HTTP API] --> ODB[(orders DB<br/>orders, outbox, inbox)]
      OR[relay] --> K
      ODB --> OR
    end
    subgraph inventory
      IDB[(inventory DB<br/>stock, reservations)]
    end
    subgraph payments
      PDB[(payments DB<br/>payments)]
    end
    K{{Kafka<br/>orders / inventory / payments events<br/>6 partitions, key = orderId}}
    K --> inventory
    K --> payments
    K --> orders
    inventory --> K
    payments --> K
```

## Run it

Requirements: Docker with Compose and Node.js 24.

```bash
npm ci
docker compose up --build --detach --wait
npm run demo
```

The demo places real orders through the HTTP API and checks each outcome:

```
ok    in stock, card works               CONFIRMED
ok    same request retried, same key     200, same order
ok    card declined                      CANCELLED (payment_failed)
ok    stock after the declined card      20
ok    product out of stock               REJECTED (out_of_stock)
ok    payment slower than the timeout    CANCELLED (payment_timeout)
ok    stock after the timeout            20
ok    late charge                        REFUNDED
      the whole story of that order in one trace: http://localhost:16686/trace/<trace id>
ok    flash sale: 50 buyers, 10 units    CONFIRMED 10, REJECTED 40, left 0
```

The APIs are documented with OpenAPI at `http://localhost:3001/docs` (orders), `:3002/docs` (inventory) and `:3003/docs` (payments). `docker compose --profile tools up -d` adds a Kafka UI on `http://localhost:8080` to browse topics, messages and consumer lag. Jaeger on `http://localhost:16686` shows the traces, and every service serves its metrics on `GET /metrics`.

A customer id starting with `declined` gets a declined card, and one starting with `slow` gets a payment that takes longer than the order timeout (5 seconds in the Compose stack). If a port is taken, move it, for example `ORDERS_PORT=3011 docker compose up --build --detach --wait` and `ORDERS_URL=http://localhost:3011 npm run demo` (also `INVENTORY_PORT`, `PAYMENTS_PORT`).

`GET /health` reports ready only when the database answers and the service's Kafka consumer has been given its partitions since start; `GET /health/live` only says the process is up ([`HealthController`](apps/orders/src/health.controller.ts), [tests](apps/orders/src/health.controller.spec.ts)). Without that distinction a fresh instance takes orders while nobody listens for their replies, and in the Compose stack those orders time out. Readiness does not follow a later broker outage: the client reconnects by itself, and taking the HTTP API out of rotation on every rebalance would do more harm.

### Load test and consistency check

```bash
k6 run -e BASE_URL=http://localhost:3001 -e INVENTORY_URL=http://localhost:3002 \
  -e RATE=50 -e DURATION=30s -e SALE=100 -e STOCK=1000 load/orders.js
node scripts/check-consistency.ts --since <time the run started>
```

[`load/orders.js`](load/orders.js) is a [k6](https://k6.io/) script with an open model: buyers arrive at a set rate whether or not the system keeps up, as on a sale day, so an overloaded system shows up as latency and dropped arrivals instead of quietly fewer requests. `SALE` opens a flash-sale limit, `0` runs without one. [`check-consistency.ts`](scripts/check-consistency.ts) then reads the three databases of the Compose stack and checks [the invariants](scripts/consistency.ts) once every order has settled: no order half way, a confirmed order has committed stock and exactly the charge the provider kept, a cancelled or rejected one has its stock, money and flash-sale units back, and every outbox is empty. Measured runs with numbers come with the next step.

## Run it on Kubernetes

Requirements: Docker with Compose (it builds the images), Node.js 24, [kind](https://kind.sigs.k8s.io/) 0.33, kubectl and Terraform 1.14 or newer.

```bash
npm run k8s:up      # builds the images, then terraform apply: cluster, operators, data, services, observability
npm run k8s:demo    # the same demo, through the gateway on http://localhost:8088
npm run k8s:down    # terraform destroy
```

The same gateway serves the observability tools by host name: Grafana on `http://grafana.localhost:8088` (the two dashboards of the platform are open without logging in), Jaeger on `http://jaeger.localhost:8088` and Prometheus on `http://prometheus.localhost:8088` (firing alerts under `/alerts`). Browsers and curl resolve `*.localhost` to this machine. `npm run k8s:up -- -var observability=false` leaves them out.

One `terraform apply` ([`deploy/terraform/kind`](deploy/terraform/kind)) creates a kind cluster with a control plane and two workers, installs the operators with Helm, kube-prometheus-stack (Prometheus and Grafana), then three charts of this repository: [`data`](deploy/helm/data) (Kafka and the databases), [`observability`](deploy/helm/observability) (trace collector, Jaeger, scrape targets, alerts, dashboards) and [`order-platform`](deploy/helm/order-platform) (migrations, services, gateway). It takes about four minutes on my machine. CI runs the same code on every push to `main` that changes the code, the charts or the scripts ([`k8s.yml`](.github/workflows/k8s.yml)).

```mermaid
flowchart LR
    client([client]) -->|localhost:8088| gw[Envoy Gateway<br/>HTTPRoutes by path]
    subgraph shop namespace
      gw --> o[orders x2..5]
      gw --> i[inventory x2..5]
      gw --> p[payments x2..5]
      o --> odb[(orders-db)]
      o --> redis[(Redis<br/>sold-out hint)]
      i --> idb[(inventory-db)]
      p --> pdb[(payments-db)]
      o & i & p <--> k{{Kafka<br/>KafkaTopics}}
    end
    strimzi[Strimzi operator] -.manages.-> k
    cnpg[CloudNativePG operator] -.manages.-> odb & idb & pdb
    subgraph observability and monitoring namespaces
      col[OpenTelemetry collector] --> jaeger[Jaeger]
      prom[Prometheus<br/>alerts] --> grafana[Grafana]
    end
    o & i & p -.traces.-> col
    prom -.scrapes.-> o & i & p
```

`export KUBECONFIG=deploy/terraform/kind/kubeconfig` gives kubectl access, for example `kubectl -n shop get pods,hpa,pdb` or `kubectl -n shop logs -l app.kubernetes.io/name=orders -f`.

## Design decisions

### Writing to the database and publishing an event

**What usually happens:** a handler saves the order and then publishes an event. If the process dies between the two, the database says "placed" and no other service ever hears about it. Publishing first has the opposite problem.

**What happens here:** the event is written to an `outbox_event` table in the same transaction as the order ([`appendToOutbox`](packages/outbox/src/outbox.ts)). A relay in the same service reads unpublished rows in insert order, publishes them and marks them sent ([`OutboxRelay`](packages/outbox/src/relay.ts)). It looks as soon as this process has committed an event, and every 100 ms in case another process left one behind. A transaction-scoped advisory lock lets one relay per database work at a time, so events of one order cannot overtake each other even with several instances running.

**What it gives:** no lost events. The price is that an event can be published twice: if the process dies after Kafka accepted a batch but before the commit, the batch goes out again. [This test](test/outbox-and-dead-letters.int-spec.ts) makes the relay fail at exactly that point.

NestJS ships a transactional outbox package ([`@nestjs/outbox`](https://www.npmjs.com/package/@nestjs/outbox)); I wrote this one by hand to show the mechanism, and a table with a poll keeps the moving parts few. With a higher event rate I would move to change data capture (Debezium reading the PostgreSQL log), which removes the extra queries.

### Receiving a message twice

**What usually happens:** consumers assume each message arrives once. Kafka delivers at least once: after a crash, a rebalance or a duplicate from an outbox, the same message comes again, and a naive handler reserves stock twice.

**What happens here:** each handler starts by inserting the message id into an `inbox_message` table in the same transaction as its effect ([`claimInbox`](packages/messaging/src/inbox.ts)). A second delivery hits the primary key, the handler does nothing, and the offset moves on.

**What it gives:** at-least-once delivery with effects that happen once. [The tests](test/inventory-concurrency.int-spec.ts) redeliver a reservation and a cancellation and check that the stock moved only once. Both tables are pruned every minute ([`prune`](packages/outbox/src/prune.ts)): published events after an hour, inbox rows after nine days. Topics keep messages for seven days and close a segment every day, and Kafka deletes only closed segments, so a message can be read for at most eight days; its inbox row outlives every copy that can still arrive.

### Selling the last unit

**What usually happens:** read the stock, check it, write the new value. Two requests read "1 left" at the same moment and both sell it.

**What happens here:** a reservation is one conditional statement per line, `UPDATE stock SET available = available - $q WHERE sku = $sku AND available >= $q` ([`Reservations.reserve`](apps/inventory/src/reservations.ts)). PostgreSQL locks the row and re-checks the condition against the committed value, so the decrement either happens on a sufficient stock or not at all. All lines of an order are reserved in one transaction, locked in SKU order so that two orders sharing products cannot deadlock; the test sends 100 two-line orders that list the same products in opposite order. A `CHECK (available >= 0)` constraint is the last line of defence.

**What it gives:** in [the concurrency test](test/inventory-concurrency.int-spec.ts) 200 orders race for 10 units: exactly 10 are reserved, 190 rejected, and the stock ends at 0. Under heavy traffic the hot row becomes the bottleneck; the load tests of the next step measure it.

### A sales limit for a flash sale

**What usually happens:** a counter of units in Redis, decremented with `DECR` before the order is written. It is fast, but the counter and the orders live in two systems: a crash between the decrement and the write loses a unit, a retried request takes a second one, a unit given back twice or a counter reset at the wrong moment sells more than the sale had.

**What happens here:** the limit is a row in the orders database ([`FlashSales`](apps/orders/src/flash-sales.ts)). The order's own transaction takes the units with one conditional statement, the same pattern as the stock, and records what the order took; the statement comes last, so the sale's row stays locked only until the commit. A buyer past the limit gets 409 with `code: sold_out` and no order is written at all, so inventory never sees the crowd. The units go back in the transaction that consumes inventory's answer that the stock was not sold (rejected, or reserved and then released after a cancellation), and the claim row is marked, so they go back exactly once. Redis keeps only a one-second note that a sale is sold out ([`sold-out-hint.ts`](apps/orders/src/sold-out-hint.ts)), so late buyers are refused without a transaction; when Redis is down, orders go to the database and the result is the same, only slower.

**What it gives:** in [the saga test](test/saga.int-spec.ts) 500 buyers race for a sale of 100 units: exactly 100 orders are written and 400 refused with `sold_out`. A declined card gives its unit back once, a retried request returns its order without taking a second unit, and with Redis stopped 30 buyers still get exactly the 5 units of the sale. The demo runs a sale of 5 units for 30 buyers.

### Deciding the order's fate

**What usually happens:** the order status is changed wherever an event is handled, and the rules end up spread over several handlers.

**What happens here:** the saga is orchestrated by the orders service, and its rules are one pure function, [`decide(status, input)`](apps/orders/src/saga.ts), tested without a database. Stock and payment events come from two topics, so they can arrive in either order: a payment can be processed before the reservation that caused it. Every input is judged against the current state, and an input that no longer matters returns no transition. The row is locked while deciding, so the consumer and the timeout job cannot both win.

**What it gives:** one place to read the whole flow, and a clear answer to "what if this event comes late". Choreography, where each service reacts to the others without a coordinator, has fewer central parts but makes the flow harder to follow and to test.

### A payment that comes too late

**What usually happens:** the order waits for payment forever, or a timeout cancels it while the charge is still in flight and the customer pays for nothing.

**What happens here:** the orders service is the only one that times orders out. When it cancels, it publishes `OrderCancelled`; inventory returns the stock and payments either refunds the charge or, if the cancellation arrived first, records the order as skipped so the reservation is never charged. The card provider is called neither inside a database transaction nor by the Kafka handler. The handler only records what has to happen (`CHARGING`, or `REFUNDING` after a cancellation) and is done; a [worker](apps/payments/src/worker.ts) takes such rows with a lease, calls the provider and records the result. A cancellation that arrives before a worker took the row skips the charge; one that arrives during the charge is noted on that row, and the charge is refunded as soon as it succeeds. Every step takes the same per-order advisory lock, so every arrival order ends in one state ([`Payments`](apps/payments/src/payments.ts)). A failed call is tried again after a growing pause, and a worker that dies mid-call leaves a lease that runs out, so another pod repeats the call; the provider gets the order id as its idempotency key and charges once.

**What it gives:** [the end-to-end test](test/saga.int-spec.ts) places an order with a slow bank, sees it cancelled with `payment_timeout`, the stock returned and the late charge refunded. [A payments test](test/payments.int-spec.ts) holds the provider's answer and drives each interleaving by hand: cancellation during the charge, before it and after it, a failed call, a worker that dies holding a lease and a declined card.

### Retries and dead letters

**What usually happens:** a message that keeps failing is retried forever and blocks its partition, or is dropped and lost.

**What happens here:** a failed message is retried with exponential backoff, five attempts by default. Then it goes to `<topic>.dlq` with headers that say why, after how many attempts and from which partition and offset ([`EventConsumer`](packages/messaging/src/consumer.ts)). A message that does not match any known event contract goes there at once, because retrying cannot fix it. An error that says the database or the network is away is different: that message is retried until it passes, with the backoff capped at five seconds, because sending a compensation to the dead-letter topic during a ten-second database restart would leave the saga half undone ([`isTransient`](packages/messaging/src/transient.ts)). The retry does not wait inside the handler: the consumer pauses the message's partition, the client goes back to the message, and the partition resumes after the backoff. With this client a handler that waited would stall more than its partition: it fetches new messages only when no handler is busy, and it answers a rebalance only while fetching.

**What it gives:** the order of events per order is kept and nothing disappears silently. A failing message holds back only its own partition, one sixth of the orders, while the others and any rebalance go on; [a test](test/outbox-and-dead-letters.int-spec.ts) keeps one message failing while a message on another partition has to be handled and a new consumer has to join the group. Handlers therefore do only short database work: the card provider is called by the payments worker, and slow work such as sending e-mail belongs on a work queue with per-message retries. That is where RabbitMQ comes in, in a later stage.

### Event contracts

Events are versioned (`OrderPlaced@1`) and validated with Zod on both ends ([`events.ts`](packages/contracts/src/events.ts)). Stored examples of every event live in [`fixtures`](packages/contracts/fixtures), and [a test](packages/contracts/src/envelope.spec.ts) makes sure the current schemas still read all of them, so a schema change cannot quietly send real messages to the dead-letter topic after a deploy.

### Retrying a request: Idempotency-Key

`POST /orders` requires an `Idempotency-Key` header. Keys are scoped to the customer. The same customer and key with the same body returns the order created the first time (200 instead of 201); with a different body it is a client bug and gets 409. A unique index on `(customer_id, idempotency_key)` settles the race when identical requests arrive at once ([`OrdersService.place`](apps/orders/src/orders.service.ts)); [the saga test](test/saga.int-spec.ts) sends eight of them in parallel and gets one order.

### The Kafka client

The services use [`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript), wrapped in a small module of their own ([`packages/messaging`](packages/messaging/src)). The Kafka transport built into NestJS depends on `kafkajs`, whose last release came out in February 2023. The producer is idempotent, so a retry inside the client cannot duplicate or reorder messages within a partition.

### Following one order through three services

**What usually happens:** automatic OpenTelemetry instrumentation follows HTTP calls between services, with the trace context in a header. Here the services never call each other: an order crosses them as events, through an outbox table and Kafka, and some steps run later from a loop of their own, so the trace would end at the first event. The Kafka client used here has no instrumentation at all.

**What happens here:** the trace context travels with the work ([`packages/telemetry`](packages/telemetry/src)). A request's span continues the caller's `traceparent` header, and its trace id goes back in `X-Trace-Id`. `appendToOutbox` stores the caller's `traceparent` inside the event. The relay publishes each event in a producer span under it and passes that span in a Kafka header, and the consumer runs the handler in a consumer span under the header, so the events the handler writes carry the trace on. Work that waits in a table keeps it too: the payments worker continues the trace stored on the payment row, and the timeout job the one stored on the order. Prisma's own spans show every query under the step that made it. Spans leave over OTLP only when `OTEL_EXPORTER_OTLP_ENDPOINT` is set; Compose sends them to Jaeger.

**What it gives:** one trace per order, from `POST /orders` through every consumer group to the refund of a late charge; the demo prints the link to that one. [The saga test](test/saga.int-spec.ts) places an order with a known trace id and checks that the request, the events of all three topics, the three consumer groups and the payment worker all belong to it.

### What the services measure

Each service serves Prometheus metrics on `GET /metrics` ([`metrics.ts`](packages/telemetry/src/metrics.ts)): request duration by route template (never by raw URL, which would make one series per order), message attempts by event and outcome (handled, retried, dead-lettered) with their duration, duplicates the inbox skipped, published events, the outbox backlog and the age of its oldest event, orders by final state with the saga's duration, provider calls by outcome, and payments waiting for a provider call. The backlog numbers come from a query every five seconds, so every pod of a service reports the same value for its database.

### Watching it on the cluster

**What usually happens:** a dashboard full of CPU and memory graphs, and alerts on them. A busy pod is not a problem for a customer, and a consumer that died reports nothing at all, so its own lag metric goes quiet exactly when it matters.

**What happens here:** Prometheus reads every pod's `/metrics` every five seconds ([`monitors.yaml`](deploy/helm/observability/templates/monitors.yaml)). Consumer lag comes from the brokers, not from the consumers: Strimzi's extra metrics component reads the committed offsets of the three consumer groups, so the lag of a dead consumer keeps growing. The gateway's Envoy proxies report the status codes clients actually got, including the errors Envoy answers itself. [The alerts](deploy/helm/observability/rules/alerts.yaml) are about symptoms a customer would feel: a consumer group falling behind, a message given up on (dead-lettered), an event waiting in an outbox, a payment waiting for the provider, a share of 5xx at the gateway. Each has [unit tests](deploy/helm/observability/rules/alerts.test.yaml) that `promtool` runs in CI with series that must and must not fire it. Two Grafana dashboards, the order flow and Kafka with the outboxes, are JSON files in the chart. The services send their spans to an OpenTelemetry collector, which passes them to Jaeger; `otel.sampleRatio` in the chart keeps a share of the orders instead of all of them, and a kept order keeps every span in every service, because the decision travels with the trace.

**What it gives:** [the cluster pipeline](scripts/k8s-observability.ts) checks after the demo that Prometheus scrapes every service pod, the lag exporter and the gateway, that the five alerts are loaded and none fires after a quiet run, that Grafana serves both dashboards and that Jaeger holds a trace crossing all three services.

### Kafka and databases on Kubernetes: operators, not hand-made StatefulSets

**What usually happens:** Kafka and PostgreSQL are installed from generic charts, topics are created by whichever application starts first, and failover, upgrades and credentials are left to scripts.

**What happens here:** [Strimzi](https://strimzi.io/) runs Kafka in KRaft mode and [CloudNativePG](https://cloudnative-pg.io/) runs one PostgreSQL cluster per service. Both are declared as resources in the [`data` chart](deploy/helm/data/templates): `Kafka`, `KafkaNodePool`, a `KafkaTopic` for every topic and dead-letter topic, and a `Cluster` for each database. The services no longer create topics (`KAFKA_CREATE_TOPICS=false`), and each one reads its connection string from the Secret the operator writes.

**What it gives:** partitions, retention and replication live in Git next to the code. On a new installation, `kafka.replicas: 3` gives every topic three replicas and `min.insync.replicas` 2 (changing it on a running cluster also needs a partition reassignment, which this setup does not include). By default, locally and in CI, one broker runs so that the stack fits a GitHub runner.

### Migrations before the new code

**What usually happens:** the application migrates its database on start. With two replicas starting at once both try, and a failed migration shows up as a crash loop.

**What happens here:** a [Job](deploy/helm/order-platform/templates/migrations.yaml) runs `prisma migrate deploy` as a Helm `pre-install` and `pre-upgrade` hook, so the new pods start only after the schema is in place, and a failed migration stops the release before any pod changes. Migrations stay additive (expand, then contract in a later release), because the old pods keep serving during the rolling update. The Job uses a separate `migrate` image with the Prisma CLI and the migrations of all three services ([`Dockerfile`](Dockerfile)), so the service images carry only their production dependencies: 534 MB instead of 974 MB, of which 333 MB is the Node.js base image. Compose does the same with a `*-migrate` service that each service waits for.

### Shutting down without losing work

**What usually happens:** Kubernetes sends SIGTERM while the load balancer still routes to the pod, the process exits in the middle of a message, and every deploy costs a few failed requests.

**What happens here:** each pod first waits five seconds in a `preStop` hook, so the gateway stops routing to it; then SIGTERM closes the HTTP server, stops the Kafka consumer after its current message, commits the offsets and publishes what is left in the outbox for up to five seconds; anything still there goes out from another instance ([`EventRuntime.stop`](packages/outbox/src/runtime.ts)). Rolling updates add a pod before removing one (`maxUnavailable: 0`), the Deployment leaves its replica count to the autoscaler so that an upgrade does not shrink a service the autoscaler has scaled out, a new pod is ready only once its consumer has partitions, and a PodDisruptionBudget keeps one pod of each service during node drains (only when a service runs more than one pod, otherwise it would block every drain). Pods run as non-root with a read-only root filesystem.

**What it gives:** [`under-load.ts`](scripts/under-load.ts) places orders through the gateway while a command runs and fails unless every request got 201, every order ended CONFIRMED with one succeeded payment, and the stock went down by exactly the number of orders. CI runs it during a rolling upgrade of all three services and while [one pod of each service goes away](scripts/k8s-kill-pods.sh): orders and inventory are deleted the normal way, and the payments container is killed with SIGKILL on its node, as in a crash. A crashed consumer keeps its partitions until its session times out (10 s here), so for that run the script also accepts orders cancelled by the saga timeout, as long as their payment was refunded or skipped and their stock returned. In the runs so far every order was confirmed anyway.

### Who can talk to whom

**What usually happens:** every pod in the cluster can open a connection to every database.

**What happens here:** NetworkPolicies ([services](deploy/helm/order-platform/templates/services.yaml), [databases](deploy/helm/data/templates/postgres.yaml)) let the gateway reach the services, each service reach only its own database and Kafka, and each database accept only its own service, its replicas and the operator. Strimzi turns `networkPolicyPeers` on the Kafka listener into a policy of its own. Redis accepts only the orders service, with a password generated into a Secret ([`redis.yaml`](deploy/helm/data/templates/redis.yaml)). The services do not call each other at all, so no service-to-service traffic is allowed. Kafka also checks who is calling: every service logs in with SCRAM-SHA-512 as its own `KafkaUser`, whose ACLs let it write only its own topic and the dead-letter topics of what it reads, read only the topics it consumes and use only its own consumer group ([`users.yaml`](deploy/helm/data/templates/users.yaml)). The operator generates the passwords into Secrets that the pods read; an `ops` superuser serves [`kafka-cli.sh`](scripts/kafka-cli.sh), which runs the Kafka tools in the broker pod, for example `scripts/kafka-cli.sh kafka-consumer-groups.sh --describe --group payments`.

**What it gives:** a bug or a leaked credential in orders cannot read payments. [`k8s-isolation.sh`](scripts/k8s-isolation.sh) checks both sides in CI: from an orders pod (its egress rules) and from a bare pod of the platform with no egress rules, which the databases and the services still turn away. It also tries to write to the payments topic as inventory, which Kafka refuses, and without a login, when Kafka closes the connection or does not answer.

### Traffic in: Gateway API

The services sit behind [Envoy Gateway](https://gateway.envoyproxy.io/) configured with the Kubernetes Gateway API ([`gateway.yaml`](deploy/helm/order-platform/templates/gateway.yaml)): one `Gateway` and an `HTTPRoute` per service, routed by path. Gateway API is the successor to Ingress, with routing rules owned by the teams that own the services. kind has no load balancer, so the proxy is exposed on a node port mapped to `localhost:8088`.

### The cluster as code

The [Terraform configuration](deploy/terraform/kind/main.tf) creates the kind cluster and every Helm release, with pinned versions of the providers, charts and node image. Helm waits for Deployments and Jobs but not for custom resources, so Terraform waits explicitly until Kafka, the topics and the databases report Ready before it installs the services. Images are tagged with a hash of their layers and config ([`k8s-up.sh`](scripts/k8s-up.sh)), so a changed image always rolls out and an unchanged rebuild does not.

## How I verify a change

| Question                                                | Where the answer comes from                                                                                                    |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| Is the saga's decision right for every state and input? | [Unit tests of `decide`](apps/orders/src/saga.spec.ts)                                                                         |
| Can two buyers take the same last unit?                 | [200 concurrent reservations against a real PostgreSQL](test/inventory-concurrency.int-spec.ts)                                |
| Does a flash sale sell more than its limit?             | [500 buyers for 100 units, a declined card, a retry and Redis stopped](test/saga.int-spec.ts)                                  |
| Do two relay instances publish out of order?            | [Two relays polling one database](test/outbox-and-dead-letters.int-spec.ts)                                                    |
| Is an event lost or applied twice after a crash?        | [Relay killed between publish and commit, then the inbox](test/outbox-and-dead-letters.int-spec.ts)                            |
| Does a poisoned message stop the consumer?              | [Dead-letter test with a failing handler and invalid JSON](test/outbox-and-dead-letters.int-spec.ts)                           |
| Does a database outage send compensations to the DLQ?   | [A handler failing as if the database were down, past the last attempt](test/outbox-and-dead-letters.int-spec.ts)              |
| Does one failing message stall the rest of the pod?     | [A message kept failing while another partition and a new consumer must get through](test/outbox-and-dead-letters.int-spec.ts) |
| Can a cancellation and a slow charge both take money?   | [Payments with the provider's answer held back](test/payments.int-spec.ts)                                                     |
| Is a charge lost when the worker dies mid-call?         | [A lease taken and never released, then another worker](test/payments.int-spec.ts)                                             |
| Do the three services agree on every outcome?           | [Saga test: three NestJS apps, PostgreSQL and Kafka in Testcontainers](test/saga.int-spec.ts)                                  |
| Can one order be followed through all three services?   | [An order sent with a known trace id, then its spans and metrics](test/saga.int-spec.ts)                                       |
| Does the packaged system work?                          | CI starts the Docker Compose stack and runs [the demo](scripts/demo.ts) against it                                             |
| Does it survive a rolling upgrade and killed pods?      | [Orders placed during both, then checked](scripts/under-load.ts), in [the cluster pipeline](.github/workflows/k8s.yml)         |
| Can one service reach another service's database?       | [Probes from an orders pod and a bare pod, Redis included](scripts/k8s-isolation.sh), in the same pipeline                     |
| Can one service write to another service's topic?       | [A write to the payments topic as inventory and without a login](scripts/k8s-isolation.sh), in the same pipeline               |
| Does an alert fire when it should, and only then?       | [promtool unit tests of the rules](deploy/helm/observability/rules/alerts.test.yaml), in CI                                    |
| Does the cluster collect what the services report?      | [Scrape targets, loaded alerts, dashboards and a trace across the services](scripts/k8s-observability.ts), in the pipeline     |

CI ([`ci.yml`](.github/workflows/ci.yml)) runs formatting, linting, type checks, unit and integration tests, the demo against the containers, chart rendering, the alert rules' unit tests and an image scan with Trivy, then pushes the images to GitHub Container Registry: the three services and `migrate`, tagged with the commit, with `main` for the newest build of the branch and with the version for a release, for example `docker pull ghcr.io/michalsalek/ecommerce-order-platform/orders:main`. CodeQL scans the code. A second pipeline ([`k8s.yml`](.github/workflows/k8s.yml)) builds the kind cluster with Terraform and runs the demo, the observability check, the isolation check, a rolling upgrade and killed pods under load.

```bash
npm run build      # Prisma clients and TypeScript
npm run lint
npm run typecheck
npm test           # unit tests
npm run test:int   # integration tests, needs Docker
```

## Engineering with AI agents

I designed the flow, the failure cases and the tests that decide whether a change is right, and coding agents implemented much of the code under that plan. I review every change against those tests and the decisions above, and I can explain each of them. The tests in this repository are the acceptance criteria I give an agent before it writes code.

## Limits

- One Kafka broker everywhere; one PostgreSQL server for the three databases in Compose and one instance per database on kind. The charts accept more (`kafka.replicas`, `postgres.instances`), but broker failover and database switchover are not exercised yet.
- The autoscaler scales on CPU. For the consumers, lag is the better signal; Prometheus has it now, but scaling on it needs a metrics adapter (KEDA or prometheus-adapter), which is not installed.
- Prometheus keeps one day of metrics and Jaeger keeps traces in memory until its pod restarts. No alert is sent anywhere: they are read in Prometheus.
- The consumers use Kafka's classic group protocol: with the default eager assignment, every pod added or removed pauses the group's partitions for a few seconds while it rebalances. That is why orders time out after 10 s on Kubernetes rather than the 5 s of the Compose demo, which cancelled some orders during an upgrade on the cluster. The newer consumer protocol (KIP-848) rebalances without stopping the group; it is not tried yet.
- Traffic inside the cluster is not encrypted: Kafka clients log in with SCRAM over a plain-text listener, and there is no service mesh. In the Compose stack Kafka has no login at all.
- The payment provider is a fake. Its idempotency records sit in a table of the payments database, which stands in for the records a real provider keeps on its side.
- v0.2.1 and v0.2.2 changed how payments record and make a charge. Older pods do not know the new states and steps, so a running v0.2.0 or v0.2.1 release is upgraded with payments stopped first ([migration 0002](apps/payments/prisma/migrations/0002_charge_outside_transaction/migration.sql), [migration 0003](apps/payments/prisma/migrations/0003_settle_in_worker/migration.sql)); fresh installs are not affected.
- Upgrading a running v0.2.1 cluster to v0.2.2 also cuts the services off from Kafka for a few minutes: the broker starts asking for a login before the new pods have one, and orders placed meanwhile time out. A Compose stack started before v0.2.2 keeps its old topic settings until it is recreated with `docker compose down`.
- `npm audit` reports advisories for `tar`, which the Kafka client's installer (node-pre-gyp) uses to unpack the client's prebuilt binary from its GitHub release. node-pre-gyp needs tar 7, no fixed 7.x exists, and tar 8 breaks the install; the images do not contain tar.
- The demo's flash sale shows correctness, not throughput. Load tests with recorded numbers come in a later stage.
- No authentication yet; the stock endpoint that sets stock levels is an operator tool for the demo.

## Next

Recorded load experiments (the limit on and off, consumers scaled out, an upgrade and a killed consumer under load) and Kafka's newer consumer group protocol (KIP-848), then a GraphQL API with live order status, an e-mail queue on RabbitMQ and a small Next.js panel.

## License

MIT
