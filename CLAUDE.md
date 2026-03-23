# CLAUDE.md — AI Assistant Guide

## Project Overview

This is a **Cloudflow streaming application** demonstrating multi-runtime stream processing using **Akka Streams** and **Apache Flink** on Kubernetes. It processes NYC taxi ride/fare data through a stateful enrichment pipeline.

**Architecture:**
```
[TaxiRide HTTP Ingress]  ─── rides topic ──▶ ┐
                                               ├──▶ [Flink Processor] ──▶ taxifares topic ──▶ [Akka Logger]
[TaxiFare HTTP Ingress]  ─── fares topic ──▶ ┘
```

The Flink processor performs stateful enrichment: joining `TaxiRide` and `TaxiFare` events by `rideId` to produce `TaxiRideFare` tuples (rideId + totalFare).

---

## Repository Structure

```
cloudlfow-flink-k8s-native/
├── build.sbt                        # Multi-module SBT build definition
├── target-env.sbt                   # Docker registry config (gitignored, copy from .example)
├── target-env.sbt.example           # Template: set cloudflowDockerRegistry/Repository
├── .scalafmt.conf                   # Scalafmt 2.3.2 config (auto-applied on compile)
├── project/
│   ├── build.properties             # SBT version: 1.4.9
│   ├── plugins.sbt                  # Scalafmt, DynVer, Avrohugger
│   └── cloudflow-plugins.sbt        # Cloudflow + contrib-flink SBT plugins
├── datamodel/                       # Avro schemas → generated Scala case classes
│   └── src/main/avro/
│       ├── taxiride.avsc            # TaxiRide (11 fields)
│       ├── taxifare.avsc            # TaxiFare (8 fields)
│       └── taxiridefare.avsc        # TaxiRideFare output (rideId, totalFare)
├── ingestor/                        # Akka Stream ingress streamlets
│   └── src/main/scala/taxiride/ingestor/
│       ├── Generator.scala          # Generates test data from embedded JSON (throttled)
│       ├── TaxiRideIngress.scala    # HTTP ingress for TaxiRide data
│       ├── TaxiFareIngress.scala    # HTTP ingress for TaxiFare data
│       └── JsonFormats.scala        # Spray JSON protocols for both types
├── processor/                       # Flink stateful processor
│   └── src/main/scala/taxiride/processor/
│       └── TaxiRideProcessor.scala  # FlinkStreamlet: joins rides + fares by rideId
├── logger/                          # Akka Stream egress
│   └── src/main/scala/taxiride/logger/
│       └── FarePerRideLogger.scala  # Logs TaxiRideFare records, commits Kafka offsets
├── taxi-ride-pipeline/              # Application blueprint (entry point)
│   └── src/main/
│       ├── blueprint/blueprint.conf # Streamlet topology + topic wiring
│       └── resources/
│           ├── local.conf           # Local Flink config (REST port 5000, checkpoint 5s)
│           └── log4j.properties     # Log4j config for local runs
├── test-data/                       # Test data + HTTP injection scripts
│   ├── send-data-rides.sh           # POST taxi rides to HTTP ingress (-p <port>)
│   ├── send-data-fares.sh           # POST taxi fares to HTTP ingress (-p <port>)
│   ├── send-data-small.sh           # Small dataset subset
│   ├── nycTaxiRides.json            # 1,254 ride records
│   ├── nycTaxiFares.json            # 627 fare records
│   ├── nycTaxiRides-small.json      # 8 records
│   └── nycTaxiFares-small.json      # 4 records
├── kind-with-registry.sh            # Creates Kind cluster with local Docker registry
├── pvc-claim.yml                    # Kubernetes PersistentVolumeClaim for Flink storage
├── strimzi-kafka-cluster.yml        # Strimzi Kafka cluster manifest
├── example-config1.conf             # Example: processor parallelism override
└── example-config2.conf             # Example processor runtime configuration
```

---

## Key Technologies & Versions

| Technology | Version |
|---|---|
| Scala | 2.12.15 |
| SBT | 1.4.9 |
| Cloudflow | 2.3.1-RC2 |
| Cloudflow Contrib (Flink) | Set via `CLOUDFLOW_CONTRIB_VERSION` env var (e.g. `0.2.0`) |
| Apache Kafka | 3.0.0 (overridden in processor) |
| Akka HTTP / Spray JSON | 10.1.12 |
| Logback | 1.2.10 |
| ScalaTest | 3.0.8 |
| Apache Commons Compress | 1.21 (overridden) |
| JVM target | 1.8 |

---

## SBT Modules

| SBT Module ID | Directory | Cloudflow Plugin | Role |
|---|---|---|---|
| `root` | `.` | `ScalafmtPlugin` | Aggregate root, no publish |
| `datamodel` | `datamodel/` | — | Avro schemas, Avrohugger codegen |
| `ingestor` | `ingestor/` | `CloudflowAkkaPlugin` | HTTP ingress streamlets |
| `processor` | `processor/` | `CloudflowNativeFlinkPlugin` | Stateful Flink processor |
| `ridelogger` | `logger/` | `CloudflowAkkaPlugin` | Egress logger streamlet |
| `taxiRidePipeline` | `taxi-ride-pipeline/` | `CloudflowApplicationPlugin` | Blueprint + app entry point |

Note: the SBT module ID `ridelogger` corresponds to the directory `logger/`.

---

## Build & Development Workflows

### Prerequisites

1. Copy and configure the Docker registry file:
   ```bash
   cp target-env.sbt.example target-env.sbt
   # Edit target-env.sbt to set cloudflowDockerRegistry and cloudflowDockerRepository
   ```

2. Set the Cloudflow contrib version:
   ```bash
   export CLOUDFLOW_CONTRIB_VERSION=0.2.0
   ```

### Build Commands

```bash
# Full build: compiles all modules + publishes Docker images + generates K8s manifest
sbt clean buildApp

# Run locally (Cloudflow sandbox)
sbt runLocal

# Compile only
sbt compile

# Run tests (processor module has parallel execution disabled)
sbt test

# Format code (also runs automatically on compile)
sbt scalafmtAll

# Check formatting without modifying
sbt scalafmtCheckAll
```

### Code Generation

Avro schemas in `datamodel/src/main/avro/*.avsc` are automatically compiled to Scala case classes by `sbt-avrohugger` during `sbt compile`. Do not manually edit generated sources.

---

## Blueprint & Streamlet Topology

The application topology is defined in `taxi-ride-pipeline/src/main/blueprint/blueprint.conf`:

```
blueprint {
  streamlets {
    generator = taxiride.ingestor.Generator       # default: generates test data
    processor = taxiride.processor.TaxiRideProcessor
    logger    = taxiride.logger.FarePerRideLogger
  }
  topics {
    rides    { producers = [generator.out-taxiride]; consumers = [processor.in-taxiride] }
    fares    { producers = [generator.out-taxifare]; consumers = [processor.in-taxifare] }
    taxifares{ producers = [processor.out];          consumers = [logger.in] }
  }
}
```

To use real HTTP ingresses instead of the generator, replace `generator` with:
```
rides = taxiride.ingestor.TaxiRideIngress
fares = taxiride.ingestor.TaxiFareIngress
```

---

## Configurable Streamlet Parameters

| Streamlet | Parameter | Default | Description |
|---|---|---|---|
| `Generator` | `throttle` | `50` | Records per second |
| `FarePerRideLogger` | `valid-logger.log-level` | `info` | Log level: debug/info/warning/error |
| `FarePerRideLogger` | `valid-logger.msg-prefix` | `valid-logger` | Prefix for log lines |
| `TaxiRideIngress` | port | `3001` | HTTP listen port |
| `TaxiFareIngress` | port | `3000` | HTTP listen port |

Runtime configuration overrides are passed via `kubectl cloudflow configure` or as `--conf` flags on deploy. See `example-config1.conf` for syntax.

---

## Flink Processor Logic

`TaxiRideProcessor.scala` — key implementation details:

- **Inputs:** `in-taxiride` (AvroInlet[TaxiRide]), `in-taxifare` (AvroInlet[TaxiFare])
- **Output:** `out` (AvroOutlet[TaxiRideFare], partitioned by `rideId`)
- **State:** `EnrichmentFunction extends RichCoFlatMapFunction`
  - `rideState: ValueState[TaxiRide]` — stores unmatched ride events
  - `fareState: ValueState[TaxiFare]` — stores unmatched fare events
- **Logic:** When a ride arrives, check if its fare is in state → emit + clear both states. When a fare arrives, check if its ride is in state → emit + clear. Only processes rides where `isStart == true`.
- **Parallelism:** `parallelExecution in Test := false` (tests are sequential)

---

## Kubernetes Deployment

### Local Cluster (Kind)

```bash
# Create Kind cluster with local registry
./kind-with-registry.sh

# Install infrastructure
helm repo add cloudflow-helm-charts https://lightbend.github.io/cloudflow-helm-charts/
helm repo add strimzi https://strimzi.io/charts/
helm repo add stable https://charts.helm.sh/stable
helm repo update

kubectl apply -f https://raw.githubusercontent.com/lightbend/cloudflow/v2.3.0/core/cloudflow-crd/kubernetes/cloudflow-crd.yaml
kubectl create namespace cloudflow
helm install strimzi strimzi/strimzi-kafka-operator --namespace cloudflow
kubectl apply -f strimzi-kafka-cluster.yml
helm install cloudflow cloudflow-helm-charts/cloudflow --namespace cloudflow \
  --version "2.3.0" \
  --set kafkaClusters.default.bootstrapServers=cloudflow-strimzi-kafka-bootstrap.cloudflow:9092 \
  --set cloudflow_operator.jvm.opts="-Dcloudflow.platform.flink-enabled=false -Dcloudflow.platform.spark-enabled=false -XX:MaxRAMPercentage=90.0 -XX:+UseContainerSupport"
helm install nfs-server-provisioner stable/nfs-server-provisioner --namespace cloudflow
kubectl create -f pvc-claim.yml -n cloudflow
```

### Deploy Application

```bash
# Build first (produces target/taxi-ride-fare.json)
export CLOUDFLOW_CONTRIB_VERSION=0.2.0
sbt buildApp

# Setup application namespace
kubectl create namespace taxi-ride-fare
kubectl create -f pvc-claim.yml -n taxi-ride-fare
kubectl create serviceaccount flink-service-account -n taxi-ride-fare
kubectl create clusterrolebinding flink-role-binding-default \
  --clusterrole=edit --serviceaccount=taxi-ride-fare:flink-service-account -n taxi-ride-fare

# Deploy
kubectl cloudflow deploy target/taxi-ride-fare.json --no-registry-credentials -v trace
```

### Flink High Availability (Production)

Deploy Flink with HA using `flink run-application --target kubernetes-application` with:
- `-Dkubernetes.jobmanager.replicas=3`
- `-Dhigh-availability=org.apache.flink.kubernetes.highavailability.KubernetesHaServicesFactory`
- `-Dhigh-availability.storageDir=file:///mnt/flink/storage/ha`
- State/checkpoint dirs under `/mnt/flink/storage/`

See `pvc-claim.yml` for the PersistentVolumeClaim that backs these paths.

### Useful kubectl Commands

```bash
# List pods
kubectl get pods -n taxi-ride-fare

# Port-forward for data injection (HTTP ingresses)
kubectl port-forward <taxi-ride-pod> -n taxi-ride-fare 3000:3000
kubectl port-forward <taxi-fare-pod> -n taxi-ride-fare 3001:3000

# Port-forward Flink JobManager UI
kubectl port-forward service/taxi-ride-fare-processor-rest 8081 -n taxi-ride-fare

# View logger output
kubectl logs <logger-pod> -n taxi-ride-fare

# Cloudflow management
kubectl cloudflow list
kubectl cloudflow status taxi-ride-fare
kubectl cloudflow undeploy taxi-ride-fare
```

### Sending Test Data

```bash
# After port-forwarding to the ingress pods:
./test-data/send-data-rides.sh -p 3000
./test-data/send-data-fares.sh -p 3001
```

---

## Code Conventions

### Scala Style

- **Scala version:** 2.12.15
- **Formatting:** Scalafmt 2.3.2, auto-applied on compile (`scalafmtOnCompile := true`)
- **Compiler flags:** `-Ywarn-unused`, `-Ywarn-unused-import`, `-deprecation`, `-feature`, `-unchecked`
- **JVM target:** 1.8
- All source files carry Apache 2.0 license headers (enforced by `sbt-header`)

### Package Structure

All streamlet classes live under `taxiride.<module>`:
- `taxiride.ingestor.*`
- `taxiride.processor.*`
- `taxiride.logger.*`

### Avro / Data Model

- Schemas are the source of truth — edit `.avsc` files, not generated Scala classes
- Generated classes appear in `datamodel/target/scala-2.12/src_managed/`
- All three schemas use `namespace: "taxiride"` and `"type": "record"`

### Cloudflow Streamlet Patterns

- Akka streamlets extend `AkkaStreamlet` or `AkkaServerStreamlet`
- Flink streamlets extend `FlinkStreamlet`
- Inlets/Outlets are declared as `val` members with type `AvroInlet[T]` / `AvroOutlet[T]`
- Configurable parameters use `CloudflowStreamletConfig` parameter descriptors
- Streamlet logic lives in `createLogic()` override

---

## Environment Variables

| Variable | Purpose |
|---|---|
| `CLOUDFLOW_CONTRIB_VERSION` | Version of `contrib-sbt-flink` plugin (e.g. `0.2.0`) — must be set before `sbt buildApp` |

---

## Known Issues / Notes

- `target-env.sbt` is required but gitignored — new contributors must create it from the `.example` template
- The Flink processor module has `parallelExecution in Test := false` to avoid state conflicts in tests
- The `minikube-linux-amd64` binary (73MB) is committed to the repo — avoid accidentally re-committing large binaries
- The Cloudflow version (`2.3.1-RC2`) is a release candidate; be aware of potential API instability
- README.md contains some raw deployment notes at the bottom that are work-in-progress (not fully cleaned up)
- GKE deployment requires `gcloud auth configure-docker` and appropriate IAM permissions for the container registry
