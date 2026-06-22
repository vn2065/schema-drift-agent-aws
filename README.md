# schema-drift-agent-aws

An AWS-native data engineering pipeline with an **AI agent that detects, classifies, and remediates schema drift** before bad data reaches the Redshift production table.

Schema drift — when an upstream data source silently changes column names, types, or structure — is one of the most common causes of silent data corruption in production pipelines. This project replaces manual schema monitoring with an autonomous AI agent backed by Amazon Bedrock Claude 3.5, wired into a three-tier cost router that handles ~99% of cases without ever calling an LLM.

**Stack:** AWS Strands SDK · Amazon Bedrock Claude 3.5 Sonnet + Haiku · S3 · AWS Glue · Amazon Redshift · SNS · CloudWatch · ECS Fargate · Bedrock AgentCore · FastAPI · Docker

---

## System Architecture

![System Architecture](docs/images/arch_system.png)

> [Open and edit in FigJam](https://www.figma.com/board/hv5OGbCpAgcXJBr1klr9Qu)

The pipeline runs left to right:

1. **Ingest** — 500k Amazon product reviews are streamed from HuggingFace and uploaded to S3 as raw CSV
2. **ETL** — AWS Glue normalises column names, coerces types, and writes Parquet to `s3://processed/`
3. **Baseline load** — v1 Parquet is COPY'd directly into Redshift; v2 (the drifted batch) is **held at the gate**
4. **Agent gate** — the 3-tier cost router inspects v2 before it can touch production
5. **Outputs** — clean data lands in Redshift; bad batches go to S3 quarantine; SNS fires alerts; CloudWatch records metrics

---

## How It Works

### The Problem

Upstream teams change data schemas without notice. When `star_rating` silently changes from `INT` to `VARCHAR`, or `review_body` is renamed to `review_text`, downstream pipelines fail — often silently, corrupting reports before anyone notices.

### The Solution

Every incoming batch is intercepted before loading. An AI agent reads the incoming schema, compares it to the registered baseline, and decides what to do:

- **No change?** Log it and move on — costs nothing.
- **New column added?** Run `ALTER TABLE` automatically and load — costs nothing.
- **Rename, drop, or type change?** Ask Claude. Claude reasons about severity, checks downstream view dependencies, and either remediates or quarantines with a full explanation in the audit log.

All decisions are immutable — every run, whether it found drift or not, is recorded in `agent_audit_log`.

---

## The Agent Workflow

When Tier 3 (LLM) is triggered, the Strands agent follows an 8-step reasoning loop using 15 specialised tools:

| Step | Tool | What it does |
|------|------|-------------|
| 1 | `query_drift_history` | Checks the audit log for repeat offenders — 3+ HIGH events in 30 days auto-escalates to CRITICAL |
| 2 | `get_incoming_schema` | Reads Parquet column metadata from S3 using PyArrow — no data movement needed |
| 3 | `get_baseline_schema` | Fetches the latest registered schema from `schema_registry` in Redshift |
| 4 | `compare_schemas` | Diffs the two schemas — detects ADD, DROP, RENAME (Levenshtein), and TYPE changes with type normalisation |
| 5 | `check_downstream_dependencies` | Queries Redshift `information_schema` for views that depend on changed columns |
| 6 | `classify_severity` | Assigns NONE / LOW / MEDIUM / HIGH / CRITICAL based on change type + history + dependencies |
| 7 | `remediate` | Executes the appropriate action: ALTER TABLE, quality-gated load, quarantine, rollback, or SNS alert |
| 8 | `log_agent_action` | Writes an immutable record to `agent_audit_log` — always runs, even on failure |

---

## 3-Tier Cost Router

![3-Tier Cost Router — Drift Decision Flow](docs/images/arch_decision_flow.png)

> [Open and edit in FigJam](https://www.figma.com/board/hv5OGbCpAgcXJBr1klr9Qu)

The router sits in front of the agent and eliminates LLM calls for the ~95% of runs that don't need them:

### Tier 1 — Rules Engine (~75% of runs, $0.00)

Pure Python schema comparison. If the incoming schema is identical to the baseline, the run is logged as `NO_DRIFT` and exits immediately. No network calls, no LLM tokens, ~10ms.

### Tier 2 — Auto-Remediation (~20% of runs, $0.00)

If the only changes are **additive** (new columns added, nothing removed or renamed), the router executes the fix automatically:

1. `ALTER TABLE ADD COLUMN` for each new column (idempotent — checks `information_schema` first)
2. Routes the load through the **data quality gate** (staging table → regex validation → promote clean / quarantine bad)
3. Registers the new schema version

No LLM needed. Zero cost.

### Tier 3 — LLM Router (~5% of runs, ~$0.003–$0.018)

Only breaking changes reach the agent: drops, renames, type changes, or anything with downstream view dependencies. The router selects the cheapest model that can handle the case:

- **MEDIUM** (e.g. rename with no dependencies) → Claude Haiku (~$0.003/run)
- **HIGH / CRITICAL** (e.g. type regression, GDPR column drop, repeat offender) → Claude Sonnet (~$0.018/run)

| Scenario | Daily cost (50 runs) | vs always-LLM |
|----------|---------------------|---------------|
| Without router | ~$4.00/day | — |
| With 3-tier router | ~$0.034/day | **99% cheaper** |
| With prompt caching | ~$0.003/day | **99.9% cheaper** |

---

## Data Quality Gate

![Data Quality Gate Flow](docs/images/arch_quality_gate.png)

> [Open and edit in FigJam](https://www.figma.com/board/hv5OGbCpAgcXJBr1klr9Qu)

Every load — whether triggered by Tier 2 auto-remediation or after Tier 3 agent approval — passes through a staging quality gate before touching the production table:

1. **Pre-landing guardian** — PyArrow reads S3 Parquet metadata before COPY. Incompatible schemas (wrong column count, bad types) are rejected here — zero data movement.

2. **All-VARCHAR staging table** — The COPY lands in `amazon_electronics_staging` where every column is `VARCHAR`. COPY never fails on type mismatch, so all 500k rows always land regardless of bad data.

3. **Row-level regex validation** — Each column is validated against its expected pattern:
   - `star_rating` → must match `^\d$` (single digit)
   - `review_date` → must match `^\d{4}-\d{2}-\d{2}$`
   - `vine` / `verified_purchase` → must be `Y` or `N`
   - `helpful_votes` → must match `^\d+$`

4. **Split decision** — If bad rows exceed 1% of the batch, the **entire batch is quarantined** to S3 and SNS fires a HIGH alert. If bad rows are under 1%, clean rows are promoted to production (with type CASTs) and bad rows are written to `amazon_electronics_errors` for investigation — the rest of the batch still loads.

5. **Schema registration** — On successful promotion, a new version row is appended to `schema_registry`.

---

## The Four Drift Scenarios

The v2 dataset intentionally introduces four types of schema drift to exercise every path through the agent:

| # | Drift Type | Column | Change | Expected Severity | What the agent does |
|---|------------|--------|--------|-------------------|---------------------|
| 1 | **ADD** | `sentiment_score` | New `FLOAT` column from an ML enrichment service | LOW | `ALTER TABLE ADD COLUMN sentiment_score FLOAT` + load |
| 2 | **RENAME** | `review_body` → `review_text` | Column renamed (Levenshtein similarity = 0.73, above 0.60 threshold) | MEDIUM | Claude Haiku: adds `review_text`, keeps `review_body` as deprecated — no data loss |
| 3 | **DROP** | `marketplace` | Column removed (GDPR single-market pivot) | HIGH | Claude Sonnet: quarantines batch + SNS alert — a dropped column breaks downstream queries |
| 4 | **TYPE** | `star_rating`: `INT` → `VARCHAR` | Type regression (upstream bug — ratings stored as strings) | HIGH | Claude Sonnet: quarantines batch + SNS alert — loading `VARCHAR` into `INT` column corrupts aggregates |

### Why these four matter

- Scenario 1 tests that the system **doesn't over-react** — adding a column is safe and should never need human approval
- Scenario 2 tests **rename detection accuracy** — the Levenshtein approach correctly identifies `review_body` → `review_text` as a rename while NOT flagging `review_body` ↔ `review_headline` (similarity = 0.54, below threshold)
- Scenario 3 tests **data governance** — dropped columns imply GDPR compliance changes and must be audited
- Scenario 4 tests **type regression detection** — the most dangerous drift type; loading `VARCHAR` into a column that aggregates in BI tools causes silent numeric errors

---

## Prerequisites

| Requirement | Version / Notes |
|-------------|----------------|
| Python | 3.11+ |
| pip | Latest |
| Docker Desktop | Latest — for local container testing |
| AWS CLI v2 | Configured with `aws configure` |
| AWS account | With permissions for S3, Glue, Redshift, IAM, SNS, CloudWatch, ECS, ECR, Bedrock |
| Amazon Bedrock | Claude 3.5 Sonnet (`claude-3-5-sonnet-20241022-v2:0`) and Haiku (`claude-3-5-haiku-20241022-v1:0`) enabled in `us-east-1` |

To enable Bedrock model access: AWS Console → Amazon Bedrock → Model access → Request access for Claude 3.5 Sonnet and Claude 3.5 Haiku.

---

## Quick Start

### 1. Clone and install

```bash
git clone https://github.com/<you>/schema-drift-agent-aws
cd schema-drift-agent-aws

# Create and activate a virtual environment
python -m venv .venv
.venv\Scripts\activate          # Windows
source .venv/bin/activate        # macOS / Linux

pip install -r requirements.txt
```

### 2. Configure environment

```bash
cp .env.example .env
```

Open `.env` and set at minimum:

```env
AWS_REGION=us-east-1
S3_BUCKET_NAME=schema-drift-demo-<your-suffix>   # must be globally unique
REDSHIFT_MASTER_PASSWORD=YourStr0ngPassw0rd!      # min 8 chars, 1 uppercase, 1 digit
```

### 3. Provision AWS resources

```bash
python run.py setup
```

This creates:
- **S3 bucket** with versioning enabled and four prefixes: `raw/`, `processed/`, `rollback-snapshots/`, `quarantine/`
- **Redshift cluster** (`dc2.large × 2`, port 5439) with all five tables pre-created
- **AWS Glue job** (Python-shell, 0.0625 DPU)
- **IAM role** for Redshift COPY from S3
- **SNS topic** for drift alerts
- **CloudWatch namespace** for custom metrics

After setup completes, copy the printed env-var block into your `.env`:

```env
REDSHIFT_HOST=schema-drift-demo-cluster.xxxxxxxx.us-east-1.redshift.amazonaws.com
REDSHIFT_ROLE_ARN=arn:aws:iam::123456789012:role/schema-drift-demo-redshift-role
SNS_TOPIC_ARN=arn:aws:sns:us-east-1:123456789012:schema-drift-demo-alerts
```

> The Redshift cluster takes ~5 minutes to reach `available` status. The `all` command below will wait for it automatically.

### 4. Run the full pipeline

```bash
python run.py all
```

This runs the following steps in sequence:

```
download  →  Stream 500k Amazon Electronics reviews from HuggingFace
upload    →  Upload baseline (v1) and drifted (v2) CSVs to S3 raw/
glue      →  Run the Glue ETL job: CSV → Parquet with type coercion
load      →  COPY v1 Parquet into Redshift + register v1 schema
agent     →  Run drift detection on v2 via the 3-tier cost router
```

Or run steps individually for inspection:

```bash
python run.py download       # Stream and save locally first
python run.py upload         # Upload both CSVs to S3
python run.py glue           # Trigger the Glue job (takes ~2 minutes)
python run.py load           # Load v1 as production baseline
python run.py agent          # Run the agent (via cost router)
python run.py agent-direct   # Bypass router — force Sonnet for all drift (testing)
```

### 5. Inspect the results

After running, check what the agent decided:

```bash
# See the drift report in the audit log
python -c "
import psycopg2, os
conn = psycopg2.connect(host=os.environ['REDSHIFT_HOST'], port=5439,
    dbname='dev', user='admin', password=os.environ['REDSHIFT_MASTER_PASSWORD'])
cur = conn.cursor()
cur.execute('SELECT run_id, severity, action_taken, reasoning FROM agent_audit_log ORDER BY created_at DESC LIMIT 5')
for row in cur.fetchall(): print(row)
"
```

### 6. Tear down

```bash
python run.py teardown
```

Deletes all `schema-drift-demo-*` resources. Redshift charges ~$0.50/hr — always tear down after the demo.

---

## Running Tests

The test suite is split into unit tests (no AWS needed) and integration tests (real AWS credentials required).

### Unit tests

```bash
# Run all unit tests
pytest tests/ -m "not integration" -v

# Run with coverage report
pytest tests/ -m "not integration" --cov=agent --cov=pipeline --cov-report=term-missing

# Run a specific test class
pytest tests/test_unit_utils.py::TestNormalizeType -v
pytest tests/test_unit_router.py::TestTier2AutoRemediation -v
```

### What the unit tests cover

| Test file | What it tests |
|-----------|--------------|
| `test_unit_utils.py` | `normalize_type()` (20+ type mappings), `column_similarity()` (Levenshtein), `retry` decorator (backoff, jitter, max attempts) |
| `test_unit_tools.py` | `compare_schemas()` (all four drift types + false-positive prevention), `execute_alter_table()` idempotency, `send_drift_alert()`, `quarantine_data()`, `rollback_schema_change()` |
| `test_unit_router.py` | Tier 1 no-drift short-circuit, Tier 2 additive routing, Tier 3 LLM routing, repeat-offender escalation, type normalisation in router |
| `test_unit_data_quality.py` | `build_where_clause()`, `QualityReport` dataclass, column-level quality assessment, regex validation for each column type |

### Integration tests

```bash
# Requires a live .env with real Redshift + S3 credentials
pytest tests/test_integration.py -m integration -v
```

Integration tests cover: Redshift connectivity, table existence, tool-level `compare_schemas` against a real cluster, and the FastAPI endpoints via `TestClient`.

---

## Docker / Local API

The agent is packaged as a multi-stage Docker image with a FastAPI HTTP server. This is the same image deployed to ECS Fargate and Bedrock AgentCore.

### Start locally

```bash
# Build and start the HTTP server on port 8080
docker-compose up agent-api
```

The `docker-compose.yml` mounts your `~/.aws` credentials read-only so the container can call AWS services without baking credentials into the image.

### Available endpoints

| Method | Endpoint | Purpose |
|--------|----------|---------|
| `GET` | `/health` | Returns `{"status": "healthy"}` — used by Docker healthcheck and ECS |
| `GET` | `/ready` | Probes Redshift + S3 connectivity — returns 200 if both are reachable, 503 if not |
| `POST` | `/invoke` | Full AgentCore-compatible invoke (accepts `inputText`, `sessionId`, routing params) |
| `POST` | `/run` | Simplified run request — accepts `table_name` and `incoming_s3_prefix` |
| `GET` | `/status/{run_id}` | Looks up a run by ID in `agent_audit_log` |

### Example calls

```bash
# Health check
curl http://localhost:8080/health

# Readiness (checks AWS connectivity)
curl http://localhost:8080/ready

# Run drift detection
curl -X POST http://localhost:8080/run \
     -H "Content-Type: application/json" \
     -d '{
       "table_name": "amazon_electronics",
       "incoming_s3_prefix": "processed/v2/",
       "use_router": true
     }'

# Check a specific run
curl http://localhost:8080/status/run-abc123
```

### One-shot pipeline runner (no HTTP server)

```bash
# Run the full pipeline inside Docker without the HTTP server
docker-compose run pipeline-runner
```

---

## Deployment

![Deployment Architecture](docs/images/arch_deployment.png)

> [Open and edit in FigJam](https://www.figma.com/board/hv5OGbCpAgcXJBr1klr9Qu)

The same Docker image can be deployed to two targets. Push to ECR first for both:

```bash
python deploy/push_to_ecr.py --tag latest
# Builds the Docker image, creates the ECR repo if needed, authenticates, and pushes
```

### Option A: ECS Fargate (recommended for scheduled batch)

```bash
python deploy/ecs_deploy.py --image-tag latest
```

Creates:
- ECS cluster `schema-drift-demo-ecs-cluster`
- ECS service `schema-drift-agent-service` (512 CPU / 1024 MB memory)
- EventBridge rule firing daily at 06:00 UTC → triggers the drift detection run
- CloudWatch log group `/ecs/schema-drift-agent`
- Least-privilege IAM roles for S3, Bedrock, SNS, CloudWatch, Glue

The service exposes the FastAPI HTTP API on port 8080 and can also be triggered ad-hoc via the `/run` endpoint.

```bash
# Stream live logs after deployment
aws logs tail /ecs/schema-drift-agent --follow
```

### Option B: Bedrock AgentCore (managed AI runtime)

```bash
python deploy/agentcore_deploy.py --image-tag latest
```

AgentCore is Amazon's fully managed runtime for AI agents. It handles auto-scaling, observability, and invocation routing without managing ECS infrastructure.

```bash
# Invoke via SDK after deployment
python - << 'EOF'
import boto3, json

client = boto3.client("bedrock-agentcore-runtime", region_name="us-east-1")
response = client.invoke_agent_runtime(
    agentRuntimeArn="<arn-from-deploy-output>",
    payload=json.dumps({
        "inputText": "Run drift detection on amazon_electronics",
        "table_name": "amazon_electronics",
        "incoming_s3_prefix": "processed/v2/"
    })
)
print(json.loads(response["output"]))
EOF
```

---

## Project Structure

```
schema-drift-agent-aws/
│
├── agent/
│   ├── utils.py              Retry decorator (exp. backoff + jitter), normalize_type(),
│   │                         column_similarity() via Levenshtein distance
│   ├── tools.py              15 Strands @tool functions — schema comparison, DDL execution,
│   │                         quarantine, rollback, SNS alerts, CloudWatch metrics, audit log
│   ├── drift_agent.py        Strands Agent + BedrockModel + 8-step system prompt
│   ├── router.py             3-tier cost router (Tier 1 rules / Tier 2 auto-DDL / Tier 3 LLM)
│   └── api.py                FastAPI HTTP wrapper — /health, /ready, /invoke, /run, /status
│
├── pipeline/
│   ├── glue_job.py           AWS Glue Python-shell ETL: lowercase cols, type coercion,
│   │                         date parsing, whitespace trim, Parquet output (0.0625 DPU)
│   ├── load_to_redshift.py   Creates all 5 Redshift tables, COPY v1 Parquet, registers v1 schema
│   ├── upload_to_s3.py       Uploads local CSVs to S3 raw/ prefix
│   └── data_quality.py       Staging-table quality gate: all-VARCHAR COPY → regex validation
│                             → row-level split (promote clean / quarantine bad)
│
├── data/
│   └── download_dataset.py   Streams 500k rows from HuggingFace amazon_us_reviews
│                             Electronics_v1_00; generates baseline + drifted CSVs
│                             (falls back to synthetic data if HuggingFace unavailable)
│
├── infra/
│   ├── setup_aws.py          Provisions S3 (versioning), Redshift (dc2.large×2), Glue job,
│   │                         IAM COPY role, SNS topic, CloudWatch namespace
│   └── teardown_aws.py       Deletes all schema-drift-demo-* resources
│
├── deploy/
│   ├── push_to_ecr.py        Creates ECR repo, authenticates Docker daemon, builds + pushes image
│   ├── ecs_deploy.py         Creates ECS cluster, task def (with Secrets Manager refs),
│   │                         service, EventBridge daily cron, CloudWatch log group
│   ├── agentcore_deploy.py   Creates AgentCore IAM role + runtime; prints invocation example
│   └── ecs_task_def.json     ECS task definition template (placeholders: ACCOUNT_ID, REGION)
│
├── tests/
│   ├── conftest.py                 Shared pytest fixtures (baseline schema, 4-drift v2 schema,
│   │                               additive-only schema, mock Redshift conn)
│   ├── test_unit_utils.py          normalize_type, column_similarity, retry decorator
│   ├── test_unit_tools.py          compare_schemas, execute_alter_table, quarantine, rollback
│   ├── test_unit_router.py         Tier 1/2/3 routing, escalation, type normalisation
│   ├── test_unit_data_quality.py   Quality gate: WHERE clause builder, regex rules, report
│   └── test_integration.py         Live AWS tests (skip if env vars absent)
│
├── docs/
│   ├── ARCHITECTURE.md       Deep-dive: agent workflow, rollback pattern, schema registry,
│   │                         CloudWatch alarms, cost breakdown, deployment walkthrough
│   └── images/               Figma-generated PNG exports of all architecture diagrams
│
├── Dockerfile                Multi-stage: builder (gcc + pip) → runtime (non-root appuser,
│                             curl healthcheck, port 8080)
├── docker-compose.yml        agent-api service + pipeline-runner one-shot profile
├── run.py                    CLI entry point — 9 commands: setup, download, upload, glue,
│                             load, agent, agent-direct, all, teardown
├── pytest.ini                testpaths=tests, integration marker registered
├── requirements.txt
└── .env.example
```

---

## Key Design Decisions

| Decision | Why it matters |
|----------|---------------|
| **Single versioned table + `schema_registry`** | Mirrors real production patterns (AWS Glue Schema Registry, Confluent Schema Registry). Every schema version is auditable; you can replay history. |
| **Pre-landing guardian (PyArrow metadata)** | Reads Parquet column metadata from S3 without moving any data. Incompatible schemas are rejected before COPY even starts — zero data pollution. |
| **All-VARCHAR staging table** | A COPY into a typed table fails the entire batch if one row has a bad value. All-VARCHAR means all 500k rows always land; bad rows are identified per-row and handled individually. |
| **3-tier cost router** | ~99% cost reduction vs always calling Claude. Rules and deterministic code handle the vast majority of cases; LLMs are reserved for genuine ambiguity. |
| **Levenshtein rename detection** | The old 4-character substring approach had false positives (`review_body` ↔ `review_headline` both contain `revi`). Levenshtein ratio correctly scores `review_body` ↔ `review_text` = 0.73 (rename) vs `review_body` ↔ `review_headline` = 0.54 (different columns). |
| **Type normalisation (`normalize_type()`)** | PyArrow uses `int32`, Redshift uses `integer`, Parquet metadata says `date32[day]`. Without normalisation, every schema comparison raises false drift. The util maps all variants to canonical families. |
| **Idempotent ALTER TABLE** | Running the agent twice on the same batch would fail with "column already exists". The tool checks `information_schema.columns` first and returns `{"skipped": true}` if the column exists — safe to retry. |
| **Rollback snapshots to S3** | Before every DDL change, the current schema is snapshotted to S3. If the data load fails after ALTER TABLE, the snapshot is used to DROP the column — leaving the table exactly as it was. |
| **Retry decorator with jitter** | Redshift TCP connections time out transiently under load. The `@retry(max_attempts=3, backoff_base=2.0)` decorator with random jitter handles this automatically without failing the run. |
| **Repeat-offender escalation** | If a table has 3+ HIGH/CRITICAL events in 30 days, the next event is automatically escalated to CRITICAL regardless of its actual severity — flagging the table as systemically unstable. |
| **Bedrock prompt caching** | The 8-step system prompt is several thousand tokens. With `BEDROCK_ENABLE_CACHE=true`, the prompt is cached on first use, reducing subsequent token costs by ~90%. |

---

## Environment Variables

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `AWS_REGION` | Yes | — | AWS region for all resources (`us-east-1` recommended — Bedrock Claude 3.5 availability) |
| `S3_BUCKET_NAME` | Yes | — | S3 bucket name (globally unique). Created by `python run.py setup`. |
| `REDSHIFT_HOST` | Yes* | — | Cluster endpoint. Printed by `setup`. Format: `<cluster>.xxxxxxxx.<region>.redshift.amazonaws.com` |
| `REDSHIFT_DB` | No | `dev` | Redshift database name |
| `REDSHIFT_USER` | No | `admin` | Redshift admin username |
| `REDSHIFT_MASTER_PASSWORD` | Yes | — | Cluster master password. Min 8 chars, 1 uppercase, 1 digit, 1 special char. |
| `REDSHIFT_PORT` | No | `5439` | Redshift cluster port |
| `REDSHIFT_ROLE_ARN` | Yes* | — | IAM role ARN that allows Redshift to COPY from S3. Printed by `setup`. |
| `BEDROCK_MODEL_ID` | No | `claude-3-5-sonnet-20241022-v2:0` | Primary model for HIGH/CRITICAL drift and full agent runs |
| `BEDROCK_MODEL_HAIKU` | No | `claude-3-5-haiku-20241022-v1:0` | Cheaper model for MEDIUM severity drift |
| `BEDROCK_ENABLE_CACHE` | No | `false` | Set to `true` to enable Bedrock prompt caching (~90% token cost reduction on system prompt) |
| `SNS_TOPIC_ARN` | No | — | SNS topic ARN for HIGH/CRITICAL drift alerts. If absent, alerts are printed to stdout only. |
| `CLOUDWATCH_NAMESPACE` | No | `SchemaDriftAgent/Pipeline` | Namespace for custom CloudWatch metrics |
| `BAD_RECORD_THRESHOLD` | No | `0.01` | Max bad-record rate (0–1) before an entire batch is quarantined instead of row-splitting |
| `SAMPLE_SIZE` | No | `500000` | Number of rows to stream from HuggingFace |

`*` These are printed automatically at the end of `python run.py setup`.

---

## CloudWatch Metrics

The agent emits five custom metrics on every run:

| Metric | Unit | Dimensions | Description |
|--------|------|-----------|-------------|
| `DriftDetected` | Count | TableName, Severity | `1` when drift found, `0` when clean |
| `SeverityLevel` | Count | TableName, Severity | 0=NONE, 1=LOW, 2=MEDIUM, 3=HIGH, 4=CRITICAL |
| `BadRecordCount` | Count | TableName, Severity | Number of rows quarantined in this batch |
| `BadRecordPct` | Percent | TableName, Severity | Percentage of bad rows vs total batch size |
| `RemediationTier` | Count | TableName, Severity | Which tier handled it: 1, 2, or 3 |

Recommended alarms to add in production:
- Alert if `DriftDetected` > 2 per hour (drift rate spike)
- Alert if `BadRecordPct` > 5% (5× the auto-quarantine threshold)
- Alert if `RemediationTier` = 3 more than once per day (LLM usage creeping up)

---

## Cost Estimate

| Resource | Rate | Notes |
|----------|------|-------|
| Redshift `dc2.large × 2` | ~$0.50/hr | **Tear down immediately after the demo** |
| S3 (few GB) | ~$0.02/month | Negligible |
| Glue Python-shell | ~$0.003/run | 0.0625 DPU × ~3 min |
| Bedrock Claude 3.5 (with router) | ~$0.034/day | 50 runs/day; 99% handled by Tier 1/2 |
| Bedrock Claude 3.5 (with caching) | ~$0.003/day | Add `BEDROCK_ENABLE_CACHE=true` |
| ECS Fargate (0.5 vCPU / 1 GB) | ~$0.01/hr | Only while running |

**The Redshift cluster is the dominant cost. Always run `python run.py teardown` when finished.**

---

## Further Reading

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — Deep-dive into every component: rollback pattern, schema registry versioning, repeat-offender detection, CloudWatch alarm examples, and the full deployment walkthrough
- [AWS Strands SDK](https://github.com/strands-agents/sdk-python) — The agent framework used to build the drift agent
- [Amazon Bedrock AgentCore](https://aws.amazon.com/bedrock/agentcore/) — The managed AI agent runtime this project deploys to
