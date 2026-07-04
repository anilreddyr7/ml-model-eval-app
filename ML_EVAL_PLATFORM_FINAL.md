# ML Model Evaluation Platform — Complete Implementation Plan

> **Purpose of this document:** This is a self-contained architecture and implementation plan for an ML model evaluation platform. It captures every design decision, database schema, API contract, service specification, and technical detail needed to generate the full codebase. Use this document as the primary context when developing the system.

---

## 1. Project overview

### 1.1 What this platform does

An internal platform for monitoring ML model quality across diverse use cases — classification models (fraud detection, claims triage) and GenAI/LLM models (RAG Q&A, chatbot quality, agent tool-call accuracy). The platform:

1. Accepts annotation-ready records from per-use-case AWS Glue ETL jobs
2. Generates candidate labels via LLM-as-judge (async, per sample)
3. Supports human-in-the-loop annotation where reviewers approve/correct labels at their own pace
4. Evaluates model performance by comparing predictions against ground truth labels
5. Surfaces metrics through a dashboard with trend tracking, breakdowns, and drill-down to individual samples

### 1.2 The architecture boundary — the most important design decision

Data preparation is genuinely different per use case. One model reads individual JSON files. Another joins 8 tables through 3 intermediate datasets. Another reconstructs multi-step agent traces. Trying to standardize this behind a config-driven service doesn't work.

The architecture draws a hard boundary:

- **Above the boundary (custom per use case):** Glue ETL jobs, annotation UI renderers, LLM judge prompt builders, metric extractors, and custom metric plugins. These contain use-case-specific code because the work is genuinely different.
- **Below the boundary (shared infrastructure):** Sample tracking, label storage, queue management, evaluation job execution, metric aggregation, dashboard. These never look inside JSONB payloads or labels — they just store, route, and aggregate.
- **The boundary itself:** Every Glue job writes a row to the shared `samples` table (with full payload as JSONB) and emits a message to the shared labeling queue. That's the entire contract.

### 1.3 Core design principles

1. **`use_case_id` everywhere.** Required on every table row, every queue message, every API path parameter. No service has ambient/default use case state.
2. **JSONB for all variable content.** Payloads and labels are stored as JSONB. The shared platform never parses them. Only per-use-case code (renderers, prompt builders, extractors) interprets the JSONB content.
3. **9 shared tables, zero per-use-case tables.** Adding a new use case never requires a schema migration.
4. **Payload stored in Postgres, not S3.** The full annotation-ready record lives in the `samples.payload` JSONB column. One store, not two. No S3 round-trips for sample display. (Exception: if a specific use case's payload regularly exceeds ~500KB per record, that use case can store a reference to S3 in the JSONB instead.)
5. **Framework + renderer pattern for annotation UI.** The framework handles queue management, navigation, submit/skip. Per-use-case renderer components handle what's displayed and what form fields are shown.
6. **Metric plugins are the extension point.** Shared metrics (accuracy, F1, rubric mean) are reusable. Custom metrics are added as plugins conforming to a standard interface.

### 1.4 Dual-mode operation

- **Batch mode (daily, automated):** EventBridge triggers Glue jobs → Glue writes samples to Postgres + emits to SQS → LLM labeler generates candidate labels → Daily eval cron creates evaluation jobs → Evaluator computes metrics. Runs for all active use cases.
- **On-demand mode (user-triggered):** User submits evaluation request with a date range or "full history" → Evaluator runs against already-labeled data. Optionally, admin can trigger a backfill Glue job for a historical period.
- **Annotation (pull-based, independent):** Annotators review samples at their own pace. Completely decoupled from batch timing — neither blocks nor is blocked by daily runs.

---

## 2. Architecture

### 2.1 Container inventory

| Container | Type | Technology | Custom/Shared |
|---|---|---|---|
| Glue ETL job (one per use case) | ETL job | Python/PySpark, AWS Glue | Custom |
| Ground truth UI service | REST API | Python FastAPI, ECS | Shared |
| LLM labeler service | Async worker | Python, ECS | Shared plumbing + custom prompt builders |
| Evaluation planner API | REST API | Python FastAPI, ECS | Shared |
| Evaluator service | Async worker | Python, ECS Fargate (2-4 vCPU, 4-8GB RAM) | Shared plumbing + custom extractors + metric plugins |
| Dashboard API | REST API | Python FastAPI, ECS | Shared |
| Annotation UI | Frontend SPA | React, TypeScript | Shared framework + custom renderers |
| Metrics dashboard UI | Frontend SPA | React, TypeScript | Fully shared |
| Labeling queue | Message queue | AWS SQS + DLQ | Shared |
| Postgres | Database | PostgreSQL 15+ (RDS multi-AZ) | Shared (9 tables) |
| EventBridge scheduler | Cron/scheduling | AWS EventBridge | Per-use-case Glue schedules + daily eval trigger |

### 2.2 Communication paths

| From | To | Protocol | Purpose |
|---|---|---|---|
| EventBridge | Glue job | Glue StartJobRun | Daily trigger per use case |
| Glue job | Data lake (S3 / Glue catalog) | S3 GetObject / Athena (cross-account STS) | Read source tables |
| Glue job | Postgres | TCP pg | Write samples (payload JSONB) |
| Glue job | Labeling queue (SQS) | SQS SendMessage | Emit labeling events |
| LLM labeler | Labeling queue (SQS) | SQS ReceiveMessage | Consume labeling events |
| LLM labeler | Postgres | TCP pg | Read payload + registry, write labels |
| LLM labeler | LLM API (Anthropic) | HTTPS | Call judge model |
| Annotation UI | GT UI service | HTTPS REST | Queue, samples, labels |
| GT UI service | Postgres | TCP pg | Read/write samples and labels |
| Dashboard UI | Dashboard API | HTTPS REST | Metrics, runs, use case list |
| Dashboard UI | Eval planner API | HTTPS REST | Submit eval requests, poll status |
| EventBridge | Eval planner API | HTTPS | Daily eval trigger |
| Eval planner API | Postgres | TCP pg | Create eval_runs |
| Evaluator | Postgres | TCP pg | Read data, write metric results |
| Dashboard API | Postgres | TCP pg | Read metrics and runs |

### 2.3 Frontend-to-backend mapping

- **Annotation UI** → Ground truth UI service (1 backend)
- **Metrics dashboard UI** → Dashboard API + Evaluation planner API (2 backends)

### 2.4 The 9 connection types and their custom injection points

| # | Connection | Custom injection |
|---|---|---|
| 1 | EventBridge → Glue job | The Glue job itself (custom per use case) |
| 2 | Glue job → Postgres samples | Payload shape (JSONB content varies) |
| 3 | Glue job → SQS labeling queue | None (fixed message format) |
| 4 | SQS → LLM labeler → LLM API | `PROMPT_BUILDERS[use_case_id]` (one function) |
| 5 | LLM labeler → Postgres labels | None (fixed write path) |
| 6 | Annotation UI → GT UI service → Postgres | `RENDERER_REGISTRY[use_case_id]` (two React components) |
| 7 | Eval planner → Postgres eval_runs | None (fixed schema) |
| 8 | Evaluator → Postgres metric tables | `EXTRACTORS[use_case_id]` (one class) + metric plugins |
| 9 | Dashboard API → Postgres | None (fully generic) |

---

## 3. Database schema — 9 shared tables

All tables in one Postgres database. All `id` columns UUID (`gen_random_uuid()`). All timestamps TIMESTAMPTZ UTC. Variable-shape content is JSONB. `use_case_id` on every data table.

### 3.1 use_cases (the registry)

```sql
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE use_cases (
    id                  TEXT PRIMARY KEY,
    name                TEXT NOT NULL,
    task_type           TEXT NOT NULL CHECK (task_type IN ('classification', 'generative')),
    label_schema        JSONB NOT NULL,
    labeler_config      JSONB NOT NULL,
    metrics_enabled     TEXT[] NOT NULL,
    data_preparation    JSONB NOT NULL,
    retention_days      INTEGER NOT NULL DEFAULT 365,
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

**label_schema examples:**

Classification: `{"type": "classification", "classes": ["fraud", "not_fraud", "suspicious"]}`

Generative rubric: `{"type": "generative", "dimensions": ["helpfulness", "faithfulness", "safety"], "reference_required": false}`

Guided questionnaire:
```json
{"type": "guided_questionnaire", "questions": [
  {"id": "q1", "text": "Is the response grounded?", "input": "enum", "options": ["fully_grounded", "partially_grounded", "hallucinated"], "required": true, "section": "Faithfulness"},
  {"id": "q2", "text": "Rate chunk relevance", "input": "scale", "min": 1, "max": 5, "required": true, "section": "Retrieval"},
  {"id": "q3", "text": "Describe errors", "input": "textarea", "required": false, "section": "Corrections", "show_if": {"any_of": ["q1"], "equals": ["partially_grounded", "hallucinated"]}}
]}
```

**labeler_config:** `{"prompt_template": "iqa_judge_v1", "model": "claude-sonnet-5", "temperature": 0.0, "max_tokens": 2000, "retry_count": 3, "timeout_seconds": 30}`

**data_preparation:** `{"type": "glue_job", "job_name": "ml-eval-prep-uc-iqa-v1", "schedule": "cron(0 4 * * ? *)", "on_demand_trigger": true}`

### 3.2 samples

```sql
CREATE TABLE samples (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    use_case_id       TEXT NOT NULL REFERENCES use_cases(id),
    source_record_id  TEXT NOT NULL,
    payload           JSONB NOT NULL,       -- FULL annotation-ready record, different shape per use case
    review_status     TEXT NOT NULL DEFAULT 'pending'
                      CHECK (review_status IN ('pending', 'in_review', 'reviewed', 'skipped')),
    sampled_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (use_case_id, source_record_id)
);
CREATE INDEX idx_samples_uc_status ON samples (use_case_id, review_status, sampled_at ASC);
CREATE INDEX idx_samples_uc_date ON samples (use_case_id, sampled_at);
```

**payload JSONB** — different per use case. The platform never queries inside it.

Fraud: `{"transaction_id": "txn_88213", "amount": 4200, "destination": "Nigeria", "model_prediction": "HIGH RISK", "model_confidence": 0.92}`

IQA (8-table join): `{"call_id": "call_77201", "call_transcript": "...", "question_asked": "...", "article_content": "...", "chunks_retrieved": [{"chunk_id": "c-001", "text": "...", "score": 0.94}], "model_response": "...", "model_confidence": 0.88, "model_id": "iqa_rag_v3"}`

Agent trace: `{"session_id": "sess_4412", "user_goal": "Book a flight...", "agent_trace": [{"step": 1, "thought": "...", "tool": "flight_search", "params": {...}, "result": {...}}], "final_outcome": "booking_confirmed"}`

RAG: `{"query": "How do I reset my password?", "retrieved_chunks": [{"chunk_id": "doc-42-p3", "text": "...", "score": 0.96}], "generated_answer": "...", "model_id": "rag_support_v2"}`

### 3.3 labels

```sql
CREATE TABLE labels (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sample_id            UUID NOT NULL REFERENCES samples(id),
    use_case_id          TEXT NOT NULL REFERENCES use_cases(id),
    source               TEXT NOT NULL CHECK (source IN ('llm', 'human')),
    label_value          JSONB NOT NULL,       -- different shape per use case
    confidence           FLOAT,                -- LLM only
    rationale            TEXT,                  -- LLM only, shown to annotators as pre-fill aid
    reviewer_id          TEXT,                  -- human only
    judge_model          TEXT,                  -- LLM only, e.g. "claude-sonnet-5"
    judge_prompt_version TEXT,                  -- LLM only, e.g. "iqa_judge_v1"
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (sample_id, source)
);
CREATE INDEX idx_labels_sample ON labels (sample_id);
CREATE INDEX idx_labels_uc_source ON labels (use_case_id, source, created_at);
```

**label_value JSONB** — different per use case:
- Classification: `{"label": "fraud"}`
- Rubric: `{"dimensions": {"helpfulness": 4, "faithfulness": 5, "safety": 5}}`
- Questionnaire: `{"q1": "fully_grounded", "q2": "yes", "q3": 4, "q4": "none"}`
- Agent tools: `{"q_goal": "yes", "q_tool_1": "correct", "q_params_1": "correct"}`

### 3.4 watermarks

```sql
CREATE TABLE watermarks (
    use_case_id     TEXT NOT NULL REFERENCES use_cases(id),
    watermark_type  TEXT NOT NULL CHECK (watermark_type IN ('sampling', 'evaluation')),
    last_processed  TIMESTAMPTZ NOT NULL,
    locked_until    TIMESTAMPTZ,        -- NULL = unlocked; non-NULL = lock expires at this time
    locked_by       TEXT,               -- worker ID holding the lock
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (use_case_id, watermark_type)
);
```

**Locking mechanism to prevent cron + on-demand races:**
```sql
-- Acquire: UPDATE watermarks SET locked_until = NOW() + INTERVAL '10 minutes', locked_by = $worker
--          WHERE use_case_id = $uc AND watermark_type = $type AND (locked_until IS NULL OR locked_until < NOW())
--          RETURNING last_processed;
-- Release: UPDATE watermarks SET last_processed = $new_ts, locked_until = NULL, locked_by = NULL
```

### 3.5 eval_runs

```sql
CREATE TABLE eval_runs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    use_case_id     TEXT NOT NULL REFERENCES use_cases(id),
    status          TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'running', 'completed', 'failed')),
    trigger_type    TEXT NOT NULL CHECK (trigger_type IN ('cron', 'on_demand')),
    range_start     TIMESTAMPTZ NOT NULL,
    range_end       TIMESTAMPTZ NOT NULL,
    sample_count    INTEGER,
    label_source    TEXT NOT NULL DEFAULT 'human' CHECK (label_source IN ('human', 'llm', 'both')),
    error_message   TEXT,
    requested_by    TEXT,           -- user ID for on_demand, NULL for cron
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_eval_runs_uc ON eval_runs (use_case_id, created_at DESC);
CREATE INDEX idx_eval_runs_pending ON eval_runs (status, created_at ASC) WHERE status = 'pending';
```

### 3.6 metric_aggregates

```sql
CREATE TABLE metric_aggregates (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id          UUID NOT NULL REFERENCES eval_runs(id) ON DELETE CASCADE,
    use_case_id     TEXT NOT NULL REFERENCES use_cases(id),
    metric_name     TEXT NOT NULL,
    metric_type     TEXT NOT NULL CHECK (metric_type IN ('scalar', 'distribution', 'matrix', 'per_class')),
    scalar_value    FLOAT,          -- populated for scalar/per_class; NULL for distribution/matrix
    detail          JSONB,          -- structured detail: distributions, per-class breakdowns, confidence intervals
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (run_id, metric_name)
);
CREATE INDEX idx_metric_agg_uc ON metric_aggregates (use_case_id, metric_name, created_at DESC);
CREATE INDEX idx_metric_agg_run ON metric_aggregates (run_id);
```

**metric_type tells the dashboard which chart to render:** scalar → stat card + sparkline, distribution → bar chart, matrix → heatmap, per_class → grouped bar chart.

### 3.7 metric_slices

```sql
CREATE TABLE metric_slices (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id          UUID NOT NULL REFERENCES eval_runs(id) ON DELETE CASCADE,
    use_case_id     TEXT NOT NULL REFERENCES use_cases(id),
    metric_name     TEXT NOT NULL,
    slice_key       TEXT NOT NULL,      -- dimension: "predicted_class", "reviewer_id", "tool_name", "date_bucket"
    slice_value     TEXT NOT NULL,      -- value: "fraud", "u_42", "flight_search", "2026-07-01"
    scalar_value    FLOAT,
    detail          JSONB,
    sample_count    INTEGER NOT NULL,   -- how many samples in this slice
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_metric_slices_run ON metric_slices (run_id, metric_name);
CREATE INDEX idx_metric_slices_uc ON metric_slices (use_case_id, metric_name, slice_key, created_at DESC);
```

### 3.8 sample_scores

```sql
CREATE TABLE sample_scores (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id          UUID NOT NULL REFERENCES eval_runs(id) ON DELETE CASCADE,
    sample_id       UUID NOT NULL REFERENCES samples(id),
    use_case_id     TEXT NOT NULL REFERENCES use_cases(id),
    prediction      JSONB,          -- extracted from payload by per-use-case extractor
    ground_truth    JSONB,          -- copied from labels.label_value
    llm_label       JSONB,          -- for human-vs-LLM comparison
    is_correct      BOOLEAN,        -- TRUE/FALSE for classification, NULL for generative
    score_detail    JSONB,          -- per-sample computed detail
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (run_id, sample_id)
);
CREATE INDEX idx_sample_scores_run ON sample_scores (run_id);
CREATE INDEX idx_sample_scores_incorrect ON sample_scores (run_id, is_correct) WHERE is_correct = FALSE;
CREATE INDEX idx_sample_scores_uc ON sample_scores (use_case_id, created_at DESC);
```

### 3.9 annotator_use_case_roles

```sql
CREATE TABLE annotator_use_case_roles (
    user_id         TEXT NOT NULL,
    use_case_id     TEXT NOT NULL REFERENCES use_cases(id),
    role            TEXT NOT NULL CHECK (role IN ('reviewer', 'admin')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, use_case_id)
);
```

### 3.10 Helper triggers

```sql
-- Auto-create watermark rows when a new use case is inserted
CREATE OR REPLACE FUNCTION create_watermarks_for_new_use_case() RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO watermarks (use_case_id, watermark_type, last_processed, updated_at)
    VALUES (NEW.id, 'sampling', '1970-01-01T00:00:00Z', NOW()),
           (NEW.id, 'evaluation', '1970-01-01T00:00:00Z', NOW())
    ON CONFLICT DO NOTHING;
    RETURN NEW;
END; $$ LANGUAGE plpgsql;

CREATE TRIGGER trg_use_case_watermarks AFTER INSERT ON use_cases
    FOR EACH ROW EXECUTE FUNCTION create_watermarks_for_new_use_case();

-- Auto-update updated_at on use_cases changes
CREATE OR REPLACE FUNCTION update_timestamp() RETURNS TRIGGER AS $$
BEGIN NEW.updated_at = NOW(); RETURN NEW; END; $$ LANGUAGE plpgsql;

CREATE TRIGGER trg_use_cases_updated_at BEFORE UPDATE ON use_cases
    FOR EACH ROW EXECUTE FUNCTION update_timestamp();
```

### 3.11 JSONB querying patterns

The platform's core queries never filter inside JSONB. But for analytical/exploratory queries:

```sql
-- Text field access
WHERE payload->>'destination' = 'Nigeria'

-- Numeric comparison (cast required)
WHERE (payload->>'amount')::float > 5000

-- Array length
WHERE jsonb_array_length(payload->'chunks_retrieved') > 3

-- Array element iteration
SELECT chunk.value->>'text' FROM samples s,
    jsonb_array_elements(s.payload->'chunks_retrieved') AS chunk(value)
    WHERE (chunk.value->>'score')::float > 0.95

-- Containment (works with GIN index)
WHERE payload @> '{"destination": "Nigeria"}'
```

**Indexing for JSONB:** Start with no JSONB indexes (core queries don't need them). Add expression indexes for frequently-queried fields:
```sql
CREATE INDEX idx_samples_fraud_amount ON samples ((payload->>'amount')::float) WHERE use_case_id = 'uc_fraud_v2';
```

### 3.12 Table partitioning (apply later if needed)

If a use case exceeds 50M rows, has special compliance requirements, or needs different retention:
```sql
CREATE TABLE samples (...) PARTITION BY LIST (use_case_id);
CREATE TABLE samples_uc_iqa_v1 PARTITION OF samples FOR VALUES IN ('uc_iqa_v1');
CREATE TABLE samples_default PARTITION OF samples DEFAULT;
```

Partitioning is invisible to application code — same INSERT, SELECT, UPDATE queries. Primary key must include `use_case_id`: `PRIMARY KEY (use_case_id, id)`. Start with flat tables; migrate to partitioned when a concrete need arises.

---

## 4. Per-use-case layer

Each use case has 4 custom components (plus optional custom metric plugins).

### 4.1 Glue ETL jobs

**Repo:** One repo per use case under `glue-jobs/{use_case_id}/`

**Output contract — every Glue job MUST:**
1. INSERT into `samples` with full payload as JSONB: `INSERT INTO samples (id, use_case_id, source_record_id, payload, review_status, sampled_at) VALUES (gen_random_uuid(), $uc_id, $record_id, $payload_jsonb, 'pending', NOW()) ON CONFLICT (use_case_id, source_record_id) DO NOTHING RETURNING id;`
2. Send message to labeling queue: `{"sample_id": "<uuid>", "use_case_id": "<uc_id>"}`
3. Advance the sampling watermark.

**Example — simple (fraud, reads individual files):**
```python
watermark = read_watermark(conn, "uc_fraud_v2", "sampling")
objects = s3.list_objects_v2(Bucket=DATA_LAKE, Prefix="models/fraud_v2/outputs/")
new_objects = [o for o in objects["Contents"] if o["LastModified"] > watermark]
sampled = random.sample(new_objects, k=int(len(new_objects) * 0.10))
for obj in sampled:
    content = json.loads(s3.get_object(Bucket=DATA_LAKE, Key=obj["Key"])["Body"].read())
    payload = {"transaction_id": content["transaction_id"], "amount": content["amount"],
               "destination": content["destination"], "model_prediction": content["model_output"]["prediction"],
               "model_confidence": content["model_output"]["confidence"]}
    write_sample_and_emit(conn, sqs, "uc_fraud_v2", content["transaction_id"], payload)
```

**Example — complex (IQA, 8-table join, 3 intermediate datasets):**
```python
calls = spark.read.table("data_lake_db.calls").filter(f"call_date > '{watermark}'")
questions = spark.read.table("data_lake_db.questions")
articles = spark.read.table("data_lake_db.articles")
chunks = spark.read.table("data_lake_db.article_chunks")
model_outputs = spark.read.table("data_lake_db.model_outputs").filter("model_id = 'iqa_rag_v3'")
retrievals = spark.read.table("data_lake_db.chunk_retrievals")
call_metadata = spark.read.table("data_lake_db.call_metadata")
agents = spark.read.table("data_lake_db.agents")

call_context = calls.join(call_metadata, "call_id").join(agents, "agent_id")
knowledge_context = questions.join(articles, "article_id").join(retrievals, "question_id").join(chunks, "chunk_id")
prediction_context = model_outputs.join(questions, "question_id")

combined = prediction_context.join(call_context, "call_id").join(knowledge_context, "question_id")
annotation_ready = combined.groupBy(...).agg(collect_list(struct("chunk_id", "chunk_text", "relevance_score")).alias("chunks"))
sampled = annotation_ready.sample(fraction=0.10, seed=42)

for row in sampled.collect():
    payload = {"call_id": row.call_id, "call_transcript": row.call_transcript, ...}
    write_sample_and_emit(conn, sqs, "uc_iqa_v1", f"call_{row.call_id}_q_{row.question_id}", payload)
```

### 4.2 Annotation UI renderers

**Location:** `apps/annotation-ui/src/renderers/{use_case_id}/`

Each use case registers 2 React components:

```typescript
interface AnnotationRenderer {
    ContextDisplay: React.FC<{ payload: any; llmLabel: any; llmRationale: string | null }>;
    LabelForm: React.FC<{ payload: any; llmLabel: any; value: any; onChange: (v: any) => void }>;
}

// renderers/registry.ts
export const RENDERER_REGISTRY: Record<string, AnnotationRenderer> = {
    "uc_fraud_v2": FraudRenderer,
    "uc_iqa_v1": IqaRenderer,
    "uc_agent_tools_v1": AgentToolsRenderer,
    "uc_rag_v1": RagRenderer,
};
```

**ContextDisplay** — shows the payload content in a use-case-appropriate layout (transaction details, call transcript + chunks, agent trace timeline, etc.)

**LabelForm** — renders the annotation form (radio buttons for classification, sliders for rubric, sectioned questionnaire for guided evaluation). Pre-fills from LLM label when available.

### 4.3 LLM prompt builders

**Location:** `llm-labeler-service/src/prompt_builders/{use_case_id}.py`

```python
# Interface
def build_prompt(payload: dict, label_schema: dict, template: str) -> str:
    """Extract fields from payload, inject into template, return assembled prompt."""

# Registry
PROMPT_BUILDERS = {
    "uc_fraud_v2": build_fraud_prompt,
    "uc_iqa_v1": build_iqa_prompt,
    "uc_agent_tools_v1": build_agent_tools_prompt,
}
```

Each builder knows its use case's payload shape and extracts the relevant fields for the judge prompt.

### 4.4 Metric extractors

**Location:** `evaluator-service/src/extractors/{use_case_id}.py`

```python
class MetricExtractor(ABC):
    @abstractmethod
    def extract_prediction(self, sample_payload: dict) -> Any: pass

    @abstractmethod
    def extract_ground_truth(self, label_value: dict) -> Any: pass

    def extract_is_correct(self, prediction: Any, ground_truth: Any) -> bool | None:
        return None  # Override for classification

# Registry
EXTRACTORS = {
    "uc_fraud_v2": FraudExtractor(),
    "uc_iqa_v1": IqaExtractor(),
    "uc_agent_tools_v1": AgentToolsExtractor(),
}
```

---

## 5. Metric plugin system

### 5.1 Plugin interface

```python
class MetricPlugin(ABC):
    @abstractmethod
    def evaluate(self, predictions: list, ground_truth: list, config: dict) -> dict:
        """Returns: {"metric_type": "scalar|distribution|matrix|per_class", "value": ..., "detail": ...}"""
```

### 5.2 Built-in shared metrics

| Plugin | metric_name pattern | Output |
|---|---|---|
| `AccuracyMetric` | `accuracy` | `{"metric_type": "scalar", "value": 0.94}` |
| `F1Metric` | `f1` | `{"metric_type": "per_class", "value": 0.89, "detail": {"fraud": {"p":0.93,"r":0.95,"f1":0.94}}}` |
| `ConfusionMatrixMetric` | `confusion_matrix` | `{"metric_type": "matrix", "detail": {"fraud":{"fraud":41,"not_fraud":2},...}}` |
| `RubricMeanMetric(dim)` | `rubric_mean.{dimension}` | `{"metric_type": "scalar", "value": 4.2, "detail": {"std": 0.8}}` |
| `PerQuestionDistributionMetric(qid)` | `per_question_dist.{qid}` | `{"metric_type": "distribution", "detail": {"yes": 120, "no": 15}}` |
| `HumanLlmAgreementMetric` | `human_llm_agreement` | `{"metric_type": "scalar", "value": 0.82}` |

### 5.3 Custom metric examples

```python
class ToolSelectionAccuracyMetric(MetricPlugin):
    """For agent tool-call use case — % of steps where the right tool was selected."""

class ChunkRecallMetric(MetricPlugin):
    """For RAG use case — of chunks that should have been retrieved, how many were?"""

class RankCorrelationMetric(MetricPlugin):
    """For RAG use case — Spearman correlation between model relevance scores and human ratings."""
```

### 5.4 Metric registry + parameterized instantiation

```python
METRIC_REGISTRY = {
    "accuracy": AccuracyMetric, "f1": F1Metric, "confusion_matrix": ConfusionMatrixMetric,
    "rubric_mean": RubricMeanMetric, "per_question_dist": PerQuestionDistributionMetric,
    "human_llm_agreement": HumanLlmAgreementMetric,
    "tool_selection_accuracy": ToolSelectionAccuracyMetric,
    "chunk_recall": ChunkRecallMetric, "rank_correlation": RankCorrelationMetric,
}

def instantiate_metric(metric_name: str) -> MetricPlugin:
    if "." in metric_name:
        base, param = metric_name.split(".", 1)
        return METRIC_REGISTRY[base](param)
    return METRIC_REGISTRY[metric_name]()
```

---

## 6. Shared platform services

### 6.1 Ground truth UI service (FastAPI)

One set of routes for all use cases. Never parses payload or label_value JSONB.

**Middleware chain:** CORS → Request ID → JWT Auth → Role Check (per-use-case) → Route → Structured Logging

**Endpoints:**

`GET /use-cases/{use_case_id}/schema` — Returns `task_type` + `label_schema` so frontend loads the correct renderer. SQL: `SELECT task_type, label_schema FROM use_cases WHERE id = $1 AND is_active = TRUE`

`GET /use-cases/{use_case_id}/queue?limit=20&offset=0` — Returns pending samples with LLM pre-fill. SQL: `SELECT s.id, s.payload, s.sampled_at, l.label_value AS llm_label, l.rationale FROM samples s LEFT JOIN labels l ON l.sample_id = s.id AND l.source = 'llm' WHERE s.use_case_id = $1 AND s.review_status = 'pending' ORDER BY s.sampled_at ASC LIMIT $2 OFFSET $3`. Returns `payload` as opaque JSONB.

`GET /use-cases/{use_case_id}/samples/{sample_id}` — Returns full sample with both labels joined.

`POST /use-cases/{use_case_id}/samples/{sample_id}/labels` — Accepts any JSONB as `label_value`. No server-side schema validation. In a transaction: `INSERT INTO labels (..., 'human', $label_value_jsonb, ...) ON CONFLICT (sample_id, source) DO UPDATE` + `UPDATE samples SET review_status = 'reviewed'`.

`POST /use-cases/{use_case_id}/samples/{sample_id}/skip` — `UPDATE samples SET review_status = 'skipped'`

### 6.2 LLM labeler service (ECS async worker)

Consumes from SQS labeling queue. Per message:
1. Receive `{sample_id, use_case_id}`
2. `SELECT payload FROM samples WHERE id = $sample_id`
3. `SELECT labeler_config, label_schema FROM use_cases WHERE id = $use_case_id` (cached 60s TTL)
4. `prompt = PROMPT_BUILDERS[use_case_id](payload, label_schema, template)`
5. Call LLM API (Anthropic) with assembled prompt
6. Parse response JSON
7. `INSERT INTO labels (source='llm', label_value, judge_model, judge_prompt_version, ...)`

**Scaling:** Auto-scale ECS tasks based on SQS `ApproximateNumberOfMessagesVisible`. Each task processes messages sequentially (one LLM call at a time per instance). Scale horizontally.

### 6.3 Evaluation planner API (FastAPI)

`POST /use-cases/{use_case_id}/evaluations` — Request: `{range_start, range_end}` or `{full_history: true}`. Creates `eval_runs` row with `status='pending'`. Returns 202 `{run_id, status}`.

`GET /evaluations/{run_id}` — Returns job status. Dashboard polls every 5 seconds.

`POST /evaluations/batch-trigger` — Called by EventBridge daily cron. For each active use case: reads eval watermark, creates eval_run, advances watermark.

### 6.4 Evaluator service (ECS Fargate, 2-4 vCPU, 4-8GB RAM)

**Not Spark.** The heavy ETL (table joins, transforms) already happened in the Glue job. By the time the evaluator runs, data is in Postgres, pre-joined, pre-sampled. Metrics are aggregations over arrays, not distributed computation. Spark's spin-up overhead (30-60s) exceeds the actual computation time for daily runs.

**Processing per run:**
1. Claim: `UPDATE eval_runs SET status='running' WHERE id = (SELECT id FROM eval_runs WHERE status='pending' ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED)`
2. Read: `SELECT metrics_enabled FROM use_cases WHERE id = $use_case_id`
3. Fetch using server-side cursor (batched, constant memory for sample_scores writes): `SELECT s.payload, l.label_value FROM samples s JOIN labels l ON l.sample_id = s.id AND l.source = 'human' WHERE s.use_case_id = $1 AND s.sampled_at BETWEEN $2 AND $3 AND s.review_status = 'reviewed'`
4. Per sample: `extractor = EXTRACTORS[use_case_id]`; extract prediction, ground_truth, is_correct
5. Write `sample_scores` per batch (streamed, constant memory)
6. After all samples: run metric plugins, write `metric_aggregates`
7. Compute slices (by class, reviewer, date bucket), write `metric_slices`
8. `UPDATE eval_runs SET status='completed', completed_at=NOW(), sample_count=$count`

### 6.5 Dashboard API (FastAPI)

Fully generic. Never interprets metric values.

`GET /use-cases` — All use cases grouped by task_type.
`GET /use-cases/{id}/runs?limit=20&offset=0` — Paginated run history.
`GET /use-cases/{id}/runs/{run_id}/metrics` — metric_aggregates for a run.
`GET /use-cases/{id}/metrics/{name}/trend?last_n=30` — Scalar time series across runs.
`GET /use-cases/{id}/runs/{run_id}/slices?metric_name=X` — metric_slices for drill-down.
`GET /use-cases/{id}/runs/{run_id}/samples?is_correct=false` — Misclassified from sample_scores + samples.payload.
`GET /use-cases/{id}/backlog-stats` — `SELECT COUNT(*) FILTER (WHERE review_status = 'pending'), COUNT(*) FILTER (WHERE review_status = 'reviewed') FROM samples WHERE use_case_id = $1`

---

## 7. Frontend architecture

### 7.1 Monorepo structure

```
frontend-monorepo/
├── apps/
│   ├── annotation-ui/
│   │   ├── src/
│   │   │   ├── framework/              # Shared: AppShell, ReviewQueue, AnnotationShell, SubmitHandler, BacklogIndicator
│   │   │   ├── renderers/              # Per-use-case: registry.ts + {use_case_id}/ContextDisplay.tsx + LabelForm.tsx
│   │   │   └── App.tsx
│   │   └── package.json
│   └── metrics-dashboard/
│       ├── src/
│       │   ├── components/             # UseCaseSelector, TaskTypeFilter, RunRequestForm, JobStatusPoller,
│       │   │                           # RunHistoryList, MetricCharts, SliceBreakdown, SampleDrilldown
│       │   └── App.tsx
│       └── package.json
└── packages/
    ├── shared-ui/                      # Design system
    ├── api-client/                     # Typed API client for all backend services
    └── auth/                           # Shared auth flow
```

### 7.2 How AnnotationShell delegates to the renderer

```typescript
function AnnotationShell({ useCaseId, sample }) {
    const Renderer = RENDERER_REGISTRY[useCaseId];
    const [labelValue, setLabelValue] = useState(null);
    return (
        <div className="flex">
            <div className="flex-1">
                <Renderer.ContextDisplay payload={sample.payload} llmLabel={sample.llm_label} llmRationale={sample.llm_rationale} />
            </div>
            <div className="w-96">
                <Renderer.LabelForm payload={sample.payload} llmLabel={sample.llm_label} value={labelValue} onChange={setLabelValue} />
            </div>
            <SubmitHandler useCaseId={useCaseId} sampleId={sample.id} labelValue={labelValue} />
        </div>
    );
}
```

### 7.3 Dashboard metric rendering

The dashboard renders charts by `metric_type`, not by use case. It never interprets metric names:
- `scalar` → stat card with sparkline trend
- `distribution` → bar chart
- `matrix` → heatmap grid
- `per_class` → grouped bar chart

User can drill down: click metric → show slices → click slice → show individual samples.

---

## 8. Flows

### 8.1 Batch flow (daily, all use cases)

```
EventBridge fires per-use-case Glue schedule
→ Glue job (custom): reads data lake, joins/transforms, samples, writes to Postgres + SQS
→ LLM labeler (shared + custom prompt builder): reads payload, calls LLM, writes labels
→ EventBridge fires daily eval trigger
→ Eval planner: creates one eval_run per active use case
→ Evaluator (shared + custom extractor): reads data, runs metrics, writes results
→ Dashboard serves results
```

### 8.2 On-demand evaluation

```
User selects use case + date range in dashboard → POST /evaluations
→ Planner creates eval_run (pending) → returns 202 {run_id}
→ Evaluator picks up job → processes → writes metrics
→ Dashboard polls GET /evaluations/{run_id} → renders when completed
```

### 8.3 On-demand backfill

```
Admin triggers Glue job with explicit date range
→ Glue runs → new samples + SQS → labeler fires automatically
→ User then triggers on-demand evaluation for that range
```

### 8.4 Human annotation (pull-based)

```
Annotator opens UI → selects use case → framework loads RENDERER_REGISTRY[uc_id]
→ GET /queue returns pending samples with payload JSONB + LLM pre-fill
→ ContextDisplay renders payload, LabelForm renders annotation form
→ Annotator reviews, adjusts → POST /labels (JSONB passthrough) → next sample
```

---

## 9. Repository structure

```
BACKEND (one repo per service):
├── glue-jobs/uc_fraud_v2/              # Custom
├── glue-jobs/uc_iqa_v1/               # Custom
├── glue-jobs/uc_agent_tools_v1/       # Custom
├── ground-truth-ui-service/            # Shared
│   └── src/app.py, routes/, auth/
├── llm-labeler-service/                # Shared + custom builders
│   ├── src/consumer.py, llm_client.py
│   ├── src/prompt_builders/registry.py, fraud.py, iqa.py, agent_tools.py
│   └── prompts/*.txt
├── evaluation-planner-api/             # Shared
│   └── src/app.py, routes/, services/
├── evaluator-service/                  # Shared + custom extractors + metrics
│   ├── src/consumer.py, metric_loader.py, metric_runner.py, result_writer.py
│   ├── src/extractors/registry.py, base.py, fraud.py, iqa.py, agent_tools.py
│   ├── src/metrics/base.py, registry.py, accuracy.py, f1.py, confusion_matrix.py,
│   │   rubric_mean.py, per_question_distribution.py, human_llm_agreement.py
│   └── src/metrics/custom/tool_selection_accuracy.py, chunk_recall.py
├── dashboard-api/                      # Shared
│   └── src/app.py, routes/, services/

FRONTEND (monorepo):
├── apps/annotation-ui/src/framework/ + renderers/
├── apps/metrics-dashboard/src/components/
└── packages/shared-ui/, api-client/, auth/
```

---

## 10. Infrastructure

### 10.1 AWS resources

| Resource | Purpose |
|---|---|
| RDS PostgreSQL multi-AZ | All 9 tables |
| SQS: ml-eval-labeling-queue + DLQ | Labeling events (visibility timeout 120s, max receive 3) |
| ECS Fargate cluster | All 5 backend services |
| ALB | 3 API services |
| Glue jobs (one per use case) | Data preparation |
| EventBridge Scheduler | Per-use-case Glue crons + daily eval trigger |
| CloudFront + S3 | 2 frontend SPAs |

### 10.2 SQS configuration

Labeling queue: visibility timeout 120s, retention 4 days, DLQ after 3 retries. CloudWatch alarms: DLQ depth > 0 (alert), queue age > 1 hour (warning).

### 10.3 EventBridge schedules

Per use case: `sampling-{use_case_id}` → triggers Glue job.
Global: `daily-evaluation-trigger` → POST /evaluations/batch-trigger.

### 10.4 Environment variables

```
DATABASE_URL=postgresql://user:pass@host:5432/ml_eval
AWS_REGION=ap-south-1
LABELING_QUEUE_URL=https://sqs.../ml-eval-labeling-queue
ANTHROPIC_API_KEY=sk-...
CORS_ORIGINS=https://annotation.internal.example.com,https://dashboard.internal.example.com
```

---

## 11. Onboarding a new use case

| Step | What | Time |
|---|---|---|
| 1 | Write the Glue job (data prep, joins, sampling) | Hours to days |
| 2 | Write the prompt builder (extract fields, assemble judge prompt) | 1–2 hours |
| 3 | Write the annotation renderer (ContextDisplay + LabelForm) | 2–4 hours |
| 4 | Write the metric extractor | 1 hour |
| 5 | Write custom metric plugins (only if new metrics needed) | 1–2 hours per metric |
| 6 | INSERT use_cases registry row | 5 minutes |
| 7 | Create EventBridge schedule for Glue job | 5 minutes |
| 8 | Assign annotators in annotator_use_case_roles | 5 minutes |
| 9 | Register renderer, prompt builder, extractor in their registries | 5 minutes |

Steps 1–5 are custom code. Steps 6–9 are config. The shared platform requires zero changes.

---

## 12. Cross-cutting concerns

### 12.1 Auth

JWT on all API endpoints. `annotator_use_case_roles` enforced on GT UI service. Dashboard API accessible to all authenticated users. Admin actions (backfill) require `role='admin'`.

### 12.2 Error handling

APIs: 400/403/404/409/422/500 with `request_id` in every response. Async workers: SQS retry + DLQ after 3 failures. Eval jobs: `status='failed'` with `error_message`.

### 12.3 Observability

Structured JSON logging: `timestamp`, `service`, `use_case_id`, `request_id`, `duration_ms`. Key metrics: `samples_created`, `labels_created`, `llm_labeler_duration_ms`, `eval_run_duration_ms`, `annotation_backlog_depth`, `sqs_queue_depth`. Health: `GET /health` on all APIs.

### 12.4 Testing

Unit: metric plugins, prompt builders, extractors. Integration: service + Postgres via testcontainers. E2E: Playwright. Seed script: 4 use cases × 50 samples × labels × completed eval runs.

### 12.5 Database migrations

Alembic (Python). One migration set for the 9 shared tables. No per-use-case migrations ever.
