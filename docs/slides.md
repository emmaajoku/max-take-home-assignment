---
marp: true
theme: default
paginate: true
---

## EV IoT Telemetry Platform
### Architecture Overview

```mermaid
flowchart LR
  V[EV Device] --> IOT[AWS IoT Core]
  IOT -->|hot| K[Kinesis]
  IOT -->|cold| F[Firehose]
  F --> S3[(S3 Data Lake)]
  K --> L1[Lambda Normalizer]
  L1 --> TS[Timestream]
  L1 --> DD[DynamoDB]
  L1 --> KA[Flink/KDA]
  KA --> EVB[EventBridge] --> SNS[SNS/Slack]
  L1 --> OA[OpenSearch]
  S3 --> GL[Glue/Athena]
  APIGW[API GW] --> SVC[ECS TS Service] --> UI[Grafana/QuickSight]
```

---

## Services & Choices

- **Ingest**: IoT Core, MQTT, mTLS
- **Stream**: Kinesis (hot), Firehose→S3 (cold)
- **Process**: Lambda (TS), Flink/CEP
- **Store**: Timestream, DynamoDB, S3/Parquet, OpenSearch
- **Notify**: EventBridge, SNS
- **Access**: API GW, ECS Fargate, Cognito
- **Observability**: CloudWatch, X-Ray, Grafana

---

## Topic Design & QoS

- Topics: `ev/{deviceId}/telemetry`, fleet: `ev/+/telemetry`
- QoS 0 for high-rate telemetry; QoS 1 for critical events
- Payloads: JSON for dev; CBOR/Protobuf for constrained networks

---

## Scalability & Resilience

- Shard-based scaling; per-device ordering
- Lambda concurrency, DLQs, retries
- Retention policies; S3 lifecycle
- Multi-AZ; idempotent writes

---

## Device Lifecycle & DR

- Fleet Provisioning, Device Shadow, Jobs (OTA)
- Cert rotation/revocation runbooks
- Multi-region ingest; S3 CRR; DynamoDB Global Tables; DR RTO<30m/RPO<5m

---

## Monitoring & Alerts

- Kinesis iterator age, throughput errors
- Lambda errors, throttles, DLQ depth
- DynamoDB throttles; Timestream latency
- SLOs: P99 ingest→available < 5s

---

## Dashboards & SLOs (Expanded)

- Dashboards: pipeline health, fleet online/offline, SOC/temps, alert MTTA
- SLOs: ingest→alert < 3s P99, API p99 < 300ms, connect ≥ 99.5%

---

## Cost Controls

- Kinesis shard autoscaling; Firehose Parquet/ZSTD
- OpenSearch ILM hot-warm-cold; ≤ 7–14d retention
- Timestream rollups; S3/Athena partitions `dt=`/`hr=` and Parquet

---

## Example Alert (Flink SQL)

```sql
SELECT t1.deviceId, t2.ts
FROM telemetry t1 JOIN telemetry t2
ON t1.deviceId=t2.deviceId AND t2.ts BETWEEN t1.ts AND t1.ts+300000
WHERE t1.socPct - t2.socPct > 15;
```
