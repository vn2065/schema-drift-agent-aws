# Architecture — schema-drift-agent-aws

## Overview

A production-grade AWS-native data engineering pipeline with an AI agent that
**detects, classifies, and remediates schema drift** before bad data touches
the Redshift production table.

---

## Full System Architecture

![System Architecture](images/arch_system.png)

> [Open and edit in FigJam](https://www.figma.com/board/hv5OGbCpAgcXJBr1klr9Qu)

The diagram shows the full pipeline: HuggingFace data streams into S3 via Glue ETL, the v2 batch is held at the agent gate where the 3-tier cost router decides remediation, and outputs fan out to Redshift, S3 quarantine, SNS, and CloudWatch.

**Component summary:**

| Layer | Components |
|-------|-----------|
| Ingestion | HuggingFace Hub → Glue ETL → S3 Parquet Store |
| Agent Gate | 3-Tier Cost Router → Data Quality Gate / Strands Drift Agent |
| Data Stores | Redshift Cluster, S3 Quarantine, Schema Registry |
| Outputs | SNS Alerts, CloudWatch custom metrics |
| Scheduling | EventBridge Cron (daily 06:00 UTC) |

---

## Drift Classification Decision Tree

![3-Tier Cost Router — Drift Decision Flow](images/arch_decision_flow.png)

> [Open and edit in FigJam](https://www.figma.com/board/hv5OGbCpAgcXJBr1klr9Qu)

The diagram shows the full routing logic from batch arrival through Tier 1 rules, Tier 2 auto-remediation, and Tier 3 LLM judgment, with severity classification and repeat-offender escalation.

**Routing summary:**

| Path | Condition | Action | LLM Cost |
|------|-----------|--------|----------|
| Tier 1 — No Drift | Schemas identical | Log only | $0.00 |
| Tier 2 — Additive | New columns only | ALTER TABLE + quality-gated COPY | $0.00 |
| Tier 3 — MEDIUM | Rename detected, no deps | Claude Haiku: add new col, keep old | ~$0.003 |
| Tier 3 — HIGH | Drop/type change | Claude Sonnet: quarantine + SNS alert | ~$0.018 |
| Tier 3 — CRITICAL | Repeat offender or view deps | Claude Sonnet: quarantine + critical alert | ~$0.018 |

---

## The Four Schema Drift Scenarios

| # | Type       | Column          | Change                              | Expected Severity | Action                    |
|---|------------|-----------------|-------------------------------------|-------------------|---------------------------|
| 1 | **ADD**    | `sentiment_score` | New `FLOAT` from ML service       | LOW               | ALTER TABLE ADD COLUMN    |
| 2 | **RENAME** | `review_body`   | → `review_text`                     | MEDIUM            | ADD new col, keep old     |
| 3 | **DROP**   | `marketplace`   | Removed (GDPR + single-market)      | HIGH              | Quarantine + alert        |
| 4 | **TYPE**   | `star_rating`   | `INT` → `VARCHAR` (regression)      | HIGH              | Quarantine + alert        |

---

## Data Quality Layer

![Data Quality Gate Flow](images/arch_quality_gate.png)

> [Open and edit in FigJam](https://www.figma.com/board/hv5OGbCpAgcXJBr1klr9Qu)

The diagram shows the staging table quality gate: pre-landing schema inspection, all-VARCHAR COPY, per-row regex validation, and the clean/quarantine split.

**Key design decisions:**

- **All-VARCHAR staging**: COPY never fails on type mismatch — all 500k rows always land
- **Pre-landing guardian**: PyArrow reads S3 Parquet metadata before COPY; rejects incompatible schema shapes early
- **Row-level split**: clean rows promote to production; bad rows go to `amazon_electronics_errors` (not discarded)
- **Batch quarantine threshold**: if bad row rate exceeds 1%, the entire batch is held in S3 quarantine rather than promoting partial data

---

## Schema Registry (Versioning Pattern)

```
schema_registry (append-only)
─────────────────────────────
id  │ table_name          │ version │ schema_json        │ registered_at
────┼─────────────────────┼─────────┼────────────────────┼──────────────
1   │ amazon_electronics  │ v1      │ {15 columns...}    │ 2024-01-01
2   │ amazon_electronics  │ v2      │ {16 columns...}    │ 2024-01-02
                                                              ▲ agent registers after successful load

The agent always reads the LATEST version as its baseline.
Every ALTER TABLE + load registers a new version row.
No rows are ever deleted or updated — pure append-only audit log.
```

---

## Rollback Pattern

```
Before every ALTER TABLE ADD COLUMN:

1. snapshot_schema_for_rollback(table_name)
      └► saves s3://bucket/rollback-snapshots/amazon_electronics/20240115T120000Z.json

2. execute_alter_table("ALTER TABLE amazon_electronics ADD COLUMN sentiment_score FLOAT")
      └► Redshift DDL committed

3. load_incoming_data(s3_parquet_prefix)
      └► If FAILS →  rollback_schema_change(snapshot_key, '["sentiment_score"]')
                          └► ALTER TABLE amazon_electronics DROP COLUMN sentiment_score
```

---

## Containerised Deployment Architecture

![Deployment Architecture](images/arch_deployment.png)

> [Open and edit in FigJam](https://www.figma.com/board/hv5OGbCpAgcXJBr1klr9Qu)

The diagram shows the Docker image built locally, pushed to Amazon ECR, and deployed to both ECS Fargate (with EventBridge daily cron) and Bedrock AgentCore (managed AI runtime), sharing S3, Redshift, Secrets Manager, and SNS.

**Deployment options:**

| Option | Runtime | Trigger | Best for |
|--------|---------|---------|----------|
| ECS Fargate | Container on managed EC2 | EventBridge cron + HTTP POST `/run` | Scheduled batch + ad-hoc API |
| Bedrock AgentCore | Managed AI agent runtime | `invoke_agent_runtime()` SDK call | Fully managed, auto-scaling |

---

## Project File Structure

```
schema-drift-agent-aws/
│
├── data/
│   └── download_dataset.py          HuggingFace → baseline + drifted CSVs
│
├── pipeline/
│   ├── upload_to_s3.py              Upload CSVs to S3 raw/
│   ├── glue_job.py                  Glue Python-shell ETL → Parquet
│   ├── load_to_redshift.py          COPY v1 Parquet + create all tables
│   └── data_quality.py             Staging-table quality gate
│
├── agent/
│   ├── utils.py                     Retry, type normalization, Levenshtein
│   ├── tools.py                     15 Strands @tool functions
│   ├── drift_agent.py               Agent definition + 8-step system prompt
│   ├── router.py                    3-tier cost router (Tier 1/2/3)
│   └── api.py                       FastAPI HTTP wrapper for containers
│
├── infra/
│   ├── setup_aws.py                 Provision S3/IAM/Redshift/Glue/SNS
│   └── teardown_aws.py              Delete all AWS resources
│
├── deploy/
│   ├── push_to_ecr.py               Build + push Docker image to ECR
│   ├── ecs_deploy.py                Deploy to ECS Fargate + EventBridge
│   ├── agentcore_deploy.py          Deploy to Bedrock AgentCore
│   └── ecs_task_def.json            ECS Fargate task definition template
│
├── tests/
│   ├── conftest.py                  Shared fixtures (schema dicts)
│   ├── test_unit_utils.py           normalize_type, column_similarity, retry
│   ├── test_unit_tools.py           compare_schemas, execute_alter_table, etc.
│   ├── test_unit_router.py          Tier 1/2/3 routing logic
│   ├── test_unit_data_quality.py    QualityReport, type-check regex, WHERE clause
│   └── test_integration.py         Real AWS integration tests (marked)
│
├── docs/
│   └── ARCHITECTURE.md              This file
│
├── Dockerfile                       Multi-stage production image
├── docker-compose.yml               Local development environment
├── run.py                           CLI entry point (9 commands)
├── pytest.ini                       Test configuration
├── requirements.txt
└── .env.example
```

---

## Observability

### CloudWatch Metrics

| Metric Name       | Unit    | Dimensions                       | Description                        |
|-------------------|---------|----------------------------------|------------------------------------|
| `DriftDetected`   | Count   | TableName, Severity              | 1 when drift found, 0 when no-drift|
| `SeverityLevel`   | Count   | TableName, Severity              | 0=NONE 1=LOW 2=MED 3=HIGH 4=CRIT  |
| `BadRecordCount`  | Count   | TableName, Severity              | # rows quarantined in this batch   |
| `BadRecordPct`    | Percent | TableName, Severity              | % bad rows vs total batch size     |
| `RemediationTier` | Count   | TableName, Severity              | 1, 2, or 3 (cost tier used)        |

### Recommended CloudWatch Alarms

```python
# Alert if drift rate spikes (more than 2 drift events in 1 hour)
alarm_drift_rate = {
    "AlarmName": "schema-drift-rate-spike",
    "MetricName": "DriftDetected",
    "Threshold": 2,
    "Period": 3600,
    "ComparisonOperator": "GreaterThanThreshold",
    "EvaluationPeriods": 1,
}

# Alert if bad record % exceeds 5% (5x the auto-quarantine threshold)
alarm_bad_records = {
    "AlarmName": "schema-drift-bad-record-spike",
    "MetricName": "BadRecordPct",
    "Threshold": 5.0,
    "Period": 3600,
    "ComparisonOperator": "GreaterThanThreshold",
}
```

---

## Cost Analysis

### Per-run cost (50 runs/day = 10 tables × 5 batches/day)

| Scenario           | Without Router | With 3-Tier Router | Savings |
|--------------------|----------------|--------------------|---------|
| 75% no-drift runs  | $3.00/day      | $0.00/day          | 75%     |
| 20% additive runs  | $0.80/day      | $0.00/day          | 20%     |
| 4% MEDIUM (Haiku)  | $0.16/day      | $0.016/day         | 90%     |
| 1% HIGH (Sonnet)   | $0.04/day      | $0.018/day         | 55%     |
| **Total/day**      | **~$4.00**     | **~$0.034**        | **~99%**|
| **Total/year**     | **~$1,460**    | **~$12**           | **99%** |

*With prompt caching ON (`BEDROCK_ENABLE_CACHE=true`): additional ~90% reduction on system prompt tokens for Tier 3 runs.*

---

## Running the Tests

```bash
# Unit tests only (no AWS needed)
pytest tests/ -m "not integration" -v

# All tests including integration (requires .env with real credentials)
pytest tests/ -v

# Integration tests only
pytest tests/test_integration.py -m integration -v

# Specific test class
pytest tests/test_unit_utils.py::TestNormalizeType -v

# With coverage
pip install pytest-cov
pytest tests/ -m "not integration" --cov=agent --cov=pipeline --cov-report=term-missing
```

---

## Deployment Walkthrough

### Local Docker

```bash
# 1. Build image
docker build -t schema-drift-agent:local .

# 2. Run HTTP server
docker-compose up agent-api

# 3. Test health
curl http://localhost:8080/health

# 4. Run drift detection via API
curl -X POST http://localhost:8080/run \
     -H "Content-Type: application/json" \
     -d '{"table_name": "amazon_electronics", "incoming_s3_prefix": "processed/v2/", "use_router": true}'
```

### ECS Fargate

```bash
# 1. Push image to ECR
python deploy/push_to_ecr.py --tag latest

# 2. Deploy to ECS
python deploy/ecs_deploy.py --image-tag latest

# 3. Logs
aws logs tail /ecs/schema-drift-agent --follow
```

### Bedrock AgentCore

```bash
# 1. Push image (same as above)
python deploy/push_to_ecr.py --tag latest

# 2. Deploy to AgentCore
python deploy/agentcore_deploy.py --image-tag latest

# 3. Invoke
python -c "
import boto3, json
client = boto3.client('bedrock-agentcore-runtime', region_name='us-east-1')
resp = client.invoke_agent_runtime(
    agentRuntimeArn='<arn-from-deploy-output>',
    payload=json.dumps({'inputText': 'run drift check', 'table_name': 'amazon_electronics'}),
)
print(resp['output'])
"
```
