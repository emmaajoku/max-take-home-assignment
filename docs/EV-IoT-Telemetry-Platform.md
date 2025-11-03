## EV IoT Telemetry Platform (Architecture & Rationale)

### Executive Summary
A scalable, fault-tolerant IoT telemetry platform for electric vehicles (EVs) that ingests real-time signals (location, battery SOC, temperature, speed) from thousands of vehicles, processes them for real-time alerts, and stores them for analytics. The design leverages AWS managed services to minimize undifferentiated heavy lifting, with Node.js/TypeScript for application logic and infrastructure-as-code.

### High-Level Architecture Diagram

![Architecture Diagram](EV-arch.png)

### Data Flow (Hot/Cold)
- Hot path: vehicle → IoT Core → Kinesis → Lambda Normalizer → Timestream (time-series), DynamoDB (last-known state), OpenSearch (fast search), Flink/CEP → EventBridge → SNS/Slack alerts.
- Cold path: vehicle → IoT Core → Firehose → S3 (raw JSON) with compaction to Parquet and Glue Catalog → analytics (Athena/QuickSight) and model training.

### Topic Design & QoS
- Topic taxonomy: `ev/{deviceId}/telemetry`, `ev/{deviceId}/shadow/update`, `ev/{deviceId}/alerts`; fleet topics: `ev/+/telemetry` for rules/aggregation.
- QoS: telemetry at QoS 0 by default; critical events (fault codes, panic) at QoS 1; avoid retained messages for high-rate telemetry to prevent burst-on-connect.
- Payload format: JSON for debuggability; CBOR or Protobuf for low-bandwidth regions; include `schemaVersion` and enforce backward compatibility in normalizer.
- Size limits: cap payload to ≤ 128 KB; split high-frequency signals into separate measures; compress at edge if network constrained.

### Core AWS Services and Choices
- AWS IoT Core: managed MQTT broker with mTLS device identity, policy-based auth, Rules Engine to route to Kinesis/Firehose. Scales to millions of connections.
- Kinesis Data Streams: durable, scalable hot-stream with shard-based throughput and enhanced fan-out. Alternative: IoT Rules directly to Lambda for very small scale; Kinesis preferred for elasticity and buffering.
- AWS Lambda (Node.js/TypeScript): normalization, validation, enrichment, and fan-out to storage. Concurrency scales with traffic; idempotent design via record keys.
- Amazon Timestream: optimized time-series storage with memory store + magnetic store tiers; SQL over time windows; built-in rollups/retention policies.
- Amazon DynamoDB: latest vehicle state (per-vehicle partition), supports conditional writes and TTL for ephemeral flags; Streams for change events.
- Amazon OpenSearch Service: fast querying for ops/search and troubleshooting (e.g., by VIN, region, error codes). Retain shorter time horizon to control cost.
  - Ingestion paths: prefer Kinesis Firehose → OpenSearch for batching/compression at scale; use a dedicated sink Lambda only when custom transforms or dynamic routing are required.
- Amazon Kinesis Data Analytics (Apache Flink): complex event processing (CEP) for real-time alerts (e.g., rapid SOC drop, overheating). Alternative: Managed Flink on MSK; KDA reduces ops.
- Amazon S3 + Glue + Athena: durable data lake storing raw and curated Parquet, partitioned by date/region/VIN. Glue Catalog for schema; Athena/QuickSight for ad-hoc analytics and BI.
- Amazon EventBridge: rules/targets for alert routing, decoupling producers (Flink, Lambdas) from consumers (SNS, ticketing webhooks, Step Functions).
- Amazon SNS: multi-channel notifications (email/SMS), Slack or Chime via HTTPS subscriptions.
- Amazon CloudWatch + X-Ray: metrics, logs, traces; Kinesis enhanced monitoring; alarms with actions.
- API Gateway + ECS Fargate (Node.js/TypeScript) or Lambda-based APIs: secure fleet APIs for dashboards and admin workflows. Cognito for user auth & SSO.
- Amazon Managed Grafana and Amazon QuickSight: operational dashboards and business reporting over Timestream/Athena.

### Data Model (Simplified)
- Telemetry payload (device → cloud):
```json
{
  "deviceId": "vin-123",
  "ts": 1730611200123,
  "loc": { "lat": 37.334, "lon": -122.009, "alt": 15 },
  "speedKph": 72.5,
  "socPct": 54.2,
  "tempC": 38.7,
  "faultCodes": ["P0A1F"],
  "fw": "1.2.3"
}
```
- Normalized event (Lambda → storages): include partition keys, schema version, derived fields (geohash, region):
```json
{
  "pk": "vin-123",
  "sk": 1730611200123,
  "schemaVersion": 2,
  "geo": { "geohash6": "9q9jxy", "region": "us-west-1" },
  "metrics": { "speedKph": 72.5, "socPct": 54.2, "tempC": 38.7 },
  "loc": { "lat": 37.334, "lon": -122.009 },
  "faults": ["P0A1F"]
}
```

### Example TypeScript Snippets
- Lambda: normalize and write to Timestream, DynamoDB, and emit to OpenSearch
```ts
import { TimestreamWriteClient, WriteRecordsCommand } from "@aws-sdk/client-timestream-write";
import { DynamoDBClient, UpdateItemCommand } from "@aws-sdk/client-dynamodb";
import { NodeHttpHandler } from "@aws-sdk/node-http-handler";
import { randomUUID } from "crypto";
import { S3Client } from "@aws-sdk/client-s3";

const tsClient = new TimestreamWriteClient({ requestHandler: new NodeHttpHandler({ connectionTimeout: 2000 }) });
const ddb = new DynamoDBClient({});

export const handler = async (event: { Records: Array<{ kinesis: { data: string } }> }) => {
  const puts = [] as Promise<any>[];
  for (const r of event.Records) {
    const decoded = Buffer.from(r.kinesis.data, "base64").toString("utf8");
    const msg = JSON.parse(decoded) as any;

    // Basic validation
    if (!msg.deviceId || !msg.ts) continue;

    // Timestream write
    puts.push(tsClient.send(new WriteRecordsCommand({
      DatabaseName: process.env.TS_DB!,
      TableName: process.env.TS_TABLE!,
      Records: [{
        Dimensions: [
          { Name: "deviceId", Value: msg.deviceId },
          { Name: "region", Value: deriveRegion(msg.loc) }
        ],
        MeasureName: "telemetry",
        MeasureValueType: "MULTI",
        MeasureValues: [
          { Name: "speedKph", Value: String(msg.speedKph), Type: "DOUBLE" },
          { Name: "socPct", Value: String(msg.socPct), Type: "DOUBLE" },
          { Name: "tempC", Value: String(msg.tempC), Type: "DOUBLE" }
        ],
        Time: String(msg.ts)
      }]
    })));

    // DynamoDB latest state (idempotent conditional update by ts)
    puts.push(ddb.send(new UpdateItemCommand({
      TableName: process.env.DDB_TABLE!,
      Key: { deviceId: { S: msg.deviceId } },
      UpdateExpression: "SET #ts = :ts, #state = :state",
      ExpressionAttributeNames: { "#ts": "ts", "#state": "state" },
      ExpressionAttributeValues: {
        ":ts": { N: String(msg.ts) },
        ":state": { S: JSON.stringify({ speedKph: msg.speedKph, socPct: msg.socPct, tempC: msg.tempC, loc: msg.loc }) }
      },
      ConditionExpression: "attribute_not_exists(#ts) OR :ts >= #ts"
    })));

    // OpenSearch: typically via Firehose or a dedicated sink Lambda for batching
  }
  await Promise.allSettled(puts);
};

function deriveRegion(loc?: { lat: number, lon: number }): string {
  if (!loc) return "unknown";
  return loc.lon < -30 ? "amer" : loc.lon < 60 ? "emea" : "apac";
}
```

- Flink SQL (Kinesis Data Analytics) alert: rapid SOC drop within 5 minutes
```sql
CREATE OR REPLACE TABLE telemetry (
  deviceId STRING,
  ts BIGINT,
  socPct DOUBLE,
  WATERMARK FOR ts AS TO_TIMESTAMP_LTZ(ts, 3) - INTERVAL '5' SECOND
) WITH (... Kinesis connector props ...);

CREATE OR REPLACE TABLE alerts (
  deviceId STRING,
  ts BIGINT,
  reason STRING
) WITH (... EventBridge/SNS sink props ...);

INSERT INTO alerts
SELECT t1.deviceId,
       t2.ts,
       'SOC drop > 15% in 5m' AS reason
FROM telemetry t1
JOIN telemetry t2
  ON t1.deviceId = t2.deviceId
  AND t2.ts BETWEEN t1.ts AND t1.ts + 5*60*1000
WHERE t1.socPct - t2.socPct > 15;
```

### Scalability and Fault Tolerance
- Horizontal scale by design:
  - IoT Core scales connections; use per-vehicle certificates and per-thing policies. Use reserved topics per device (`ev/{deviceId}/telemetry`).
  - Kinesis: shard-based scaling (1 MB/s in, 2 MB/s out per shard). Use partition key = `deviceId` (or geohash) to preserve ordering per device. Enable enhanced fan-out for multiple consumers.
  - Lambda: reserved concurrency to protect downstreams; batch size, retries, and DLQs configured. Idempotency via conditional writes and deterministic keys.
  - Timestream: leverage memory/magnetic stores and retention policies; pre-create tables and tune dimensions.
  - DynamoDB: on-demand or auto scaling; adaptive capacity; GSI for queries by region/lastSeen.
  - S3: virtually unlimited scale; lifecycle to Glacier for cost control; partitioned paths `dt=YYYY-MM-DD/region=.../`.
- Backpressure and durability:
  - Kinesis buffers during downstream slowdowns; consumers use checkpoints.
  - Firehose does durable retries to S3; failed records go to S3 backup.
  - DLQs for Lambda; failed alerts routed to EventBridge + SQS for replay.
- Multi-AZ resilience across services; no single-instance dependencies.
- Safe deployments: CI/CD with canaries, phased shard scaling, feature flags for new sinks.

### Monitoring, Metrics, and Alerting
- Service health & throughput:
  - IoT Core: number of connected devices, publish/subscribe errors, auth failures.
  - Kinesis: IncomingBytes/Records, IteratorAge, ReadProvisionedThroughputExceeded, WriteProvisionedThroughputExceeded.
  - Lambda: Invocations, Duration, Throttles, Errors, DLQ depth; enhanced logging with structured JSON.
  - Timestream: write rejects, CPU/memory; query latency SLOs.
  - DynamoDB: ThrottledRequests, ConditionalCheckFailed, Consumed/Provisioned capacity; latency percentiles.
  - Firehose/S3: DeliveryToS3.Success, backup counts; S3 4xx/5xx.
  - Flink/KDA: checkpoint duration/failures, backpressure, records in/out, lag.
- End-to-end SLOs:
  - P99 ingestion-to-availability in Timestream < 5s; alert if > 15s for 5m.
  - P99 ingestion-to-alert dispatch < 3s for critical conditions.
  - Device connect success rate ≥ 99.5% hourly.
  - P99 API latency < 300ms; 99.9% availability monthly.
- Observability:
  - CloudWatch dashboards per pipeline (ingest, process, store). X-Ray for API traces. Centralized logs in OpenSearch with retention.
- Alerting routes:
  - Critical pages to on-call (PagerDuty/SNS SMS). Warnings to Slack/Chime. Ticket creation via EventBridge → webhook.

#### Dashboards (examples)
- Ingest pipeline: Kinesis IteratorAge, IncomingRecords, Lambda Errors/Throttles, DLQ depth.
- Device fleet: devices online/offline by region, publish error rate, cert auth failures.
- Telemetry KPIs: SOC distribution, temperature exceedances, average speed by region.
- Alerts: rate by type, dedup suppressions, MTTA/MTTR.

#### Alert Hygiene
- Deduplicate by device + reason window; rate limit non-critical alerts.
- Include runbook links; assign ownership by alert category; weekly review to tune thresholds.

### Cost Controls
- Kinesis: autoscale shards; enable enhanced fan-out only for multi-consumers; compress payloads.
- Firehose: tune buffer size/interval for Parquet compaction; use Snappy or ZSTD; dynamic partitioning to reduce small files.
- OpenSearch: hot-warm-cold tiers, index lifecycle policies, shard count aligned to data; retention ≤ 7–14 days for ops logs.
- Timestream: aggressive memory-store retention, rollups to magnetic store; drop unused dimensions.
- S3/Athena: partition by `dt=YYYY-MM-DD/hr=HH/region=...`; use columnar Parquet+ZSTD; CTAS to compact small files; enforce per-query cost guardrails.
- DynamoDB: on-demand to start; autoscaling with max caps; use sparse GSIs judiciously; TTL for ephemeral items.

### Security and Compliance
- Device identity with X.509 certs (mTLS). Per-thing IoT policies with least privilege.
- Data encryption at rest (KMS) and in transit (TLS). VPC endpoints for private data plane.
- IAM roles with least privilege; scoped access for analytics users via Lake Formation.
- PII handling: optional pseudonymization at edge; regional data residency via buckets and per-region stacks.

### Device Lifecycle & Fleet Operations
- Provisioning at scale: IoT Fleet Provisioning (claim certificates), Just-In-Time Provisioning (JITP) for factory flow, and per-thing policies bound to `ev/{deviceId}/*` topics.
- Device Shadow: maintain desired/reported state for config flags (e.g., telemetry frequency, geofence sets). Shadow updates audited in CloudWatch Logs and delivered to S3.
- Jobs for OTA: staged/percentile rollouts with abort/timeout policies; artifacts stored in S3 signed with KMS; device agent verifies signature before applying.
- Certificate rotation and revocation: short-lived client certs with scheduled rotation; CA revocation triggers policy detach; operational runbook to quarantine a VIN.
- Edge payload hygiene: JSON or CBOR framing; optional protobuf for bandwidth-constrained markets; backpressure handling and local queue with exponential retry.

### Multi-Region Strategy & Disaster Recovery
- Ingest: deploy stacks per region (e.g., us-west-2, eu-west-1). Devices resolve regional IoT Core endpoints via manufacturing config or Route 53 latency routing with health checks.
- Data: S3 Cross-Region Replication for the data lake; DynamoDB Global Tables for `vehicle-state` (latest), Timestream per region with Athena federation for cross-region queries.
- Search: OpenSearch cross-cluster search or per-region clusters with shorter retention; central ops can query via federated dashboards.
- Control plane: EventBridge global endpoints for failover; API layer uses Route 53 health checks and multi-region API Gateway with failover routing.
- DR posture: RTO < 30 minutes and RPO < 5 minutes for hot path using Kinesis enhanced fan-out consumers with checkpointing; quarterly game days to validate failover.

### APIs and Dashboards
- API Gateway + ECS Fargate (Node.js/TS) for fleet APIs: query latest state from DynamoDB, time-series from Timestream, reports via Athena.
- Dashboards:
  - Managed Grafana over Timestream (live metrics, maps layer via geohashes).
  - QuickSight over Athena/S3 for historical trends and reports.

### Deployment & IaC
- AWS CDK in TypeScript for all stacks (IoT policies/rules, Kinesis, Lambda, Timestream, DynamoDB, Firehose, S3, Glue, KDA, EventBridge, API, ECS, Cognito).
- Environments: dev/test/prod with separate accounts, CI/CD via GitHub Actions or CodePipeline. Unit + integration tests; canary tests for APIs.

### Trade-offs and Alternatives
- Kinesis vs MSK (Kafka): Kinesis is simpler ops; MSK may reduce costs at very high steady throughput and provides Kafka ecosystem.
- Timestream vs DynamoDB-only: Timestream simplifies time-series queries/rollups; DynamoDB can work but adds complexity for aggregations.
- OpenSearch optional: keep only if fast operational search/debug is required; otherwise rely on CloudWatch Logs Insights to reduce cost.
- Lambda vs ECS for processors: Lambda excels at bursty traffic; ECS preferred for long-running enrichment or custom runtimes.


### Appendix: Example IoT Rule to Kinesis (SQL)
```sql
SELECT
  topic(2) as deviceId,
  *
FROM '/ev/+/telemetry'
```

### Appendix: Example CDK Sketch (TypeScript)
```ts
import { Stack, StackProps, aws_kinesis as kinesis, aws_lambda_nodejs as lambda } from 'aws-cdk-lib';

export class TelemetryStack extends Stack {
  constructor(scope: any, id: string, props?: StackProps) {
    super(scope, id, props);

    const stream = new kinesis.Stream(this, 'TelemetryStream', { shardCount: 4 });

    new lambda.NodejsFunction(this, 'NormalizerFn', {
      entry: 'services/normalizer.ts',
      environment: { TS_DB: 'telemetry', TS_TABLE: 'events', DDB_TABLE: 'vehicle-state' }
    });
  }
}
```


