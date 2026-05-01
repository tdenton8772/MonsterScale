# GemSpark Prompt — Monster Scale Summit 2026

I have uploaded a PDF of my slide template ("Tyler Denton_Monster Scale Summit 2026 Template.pdf"). Use this template's exact styling, colors, fonts, and layout patterns for every slide. Match the dark navy background (#0F1040), the gradient accent colors (#15D2A8 teal, #0D72FF blue, #7933FF purple), the header font (Archivo), and the body font (Roboto / Roboto Condensed). Use the template's slide layouts — title slides, section dividers, two-column layouts, bullet layouts, and big-title slides — as shown in the uploaded PDF.

Create a 16-slide presentation for a 17-minute technical talk at Monster Scale Summit 2026. The speaker is Tyler Denton, Senior Solutions Architect at ScyllaDB. The audience is technical (engineers, architects, data teams). The tone is confident, practical, and demo-driven — not salesy. Minimal text per slide — this is a talk, not a document. Two live demos will be run during the presentation.

---

## Slide 1: Title Slide

Use the template's title slide layout.

**Vector Search in Action**
Beyond Chatbots — Similarity at Scale

Tyler Denton
Senior Solutions Architect, ScyllaDB

Monster Scale Summit 2026

---

## Slide 2: About Me

Use the template's bio slide layout with photo placeholder.

Tyler Denton (he/him)
Senior Solutions Architect, ScyllaDB

- Expertise in vector search and distributed databases
- Specializes in high-scale data architectures for real-time systems
- Focus on practical AI/ML applications beyond simple prototypes

github.com/tylerdenton
linkedin.com/in/tylerdenton
@tyler_db

---

## Slide 3: Agenda

Use the template's agenda slide layout.

Two live demos, one database.

1. The Vector Opportunity
2. RAG with Hybrid Memory — three memory layers in one store
3. Anomaly Detection at Scale — three detection paths, only one needs rules
4. Why ScyllaDB Matters
5. Key Takeaways

---

## Slide 4: The Problem

Use the template's two-column layout.

Header: "The Old Way Is Brittle"

Left column — "We want to answer":
- "What did we say before?" → Redis caches
- "What documents are relevant?" → Custom search pipelines
- "Is this device behaving weird?" → Rule engines & thresholds

Right column — "The problem":
- Hard to maintain at scale
- Rigid — every edge case is a new rule
- Separate systems for each concern
- Brittle and expensive to operate

---

## Slide 5: Key Insight

Use the template's big slide title layout.

Two large contrasting lines, centered:

THE OLD WAY: "Match these rules"
THE VECTOR WAY: "Find things that look like this"

Smaller subtext below: One conceptual shift. Rigid logic → semantic similarity.

---

## Slide 6: Part 1 — RAG & Hybrid Memory

Use the template's section divider layout.

"Part 1: Retrieval Augmented Generation"
Subtitle: Hybrid Memory Pattern with ScyllaDB

---

## Slide 7: Hybrid Memory Architecture

Use the template's content slide layout with three columns or a table.

Header: "Three Memory Layers, One Database"

Three columns:

Short-Term Memory:
- Recent conversation turns
- TTL table — auto-expires after 1 hour
- ScyllaDB TTL feature

Long-Term Memory:
- Conversation embeddings stored as vectors
- Retrieved by similarity search
- ScyllaDB ANN vector index

Document Memory:
- Uploaded documents chunked and embedded
- Retrieved by semantic search
- ScyllaDB ANN vector index

Bottom callout in accent color: "No Redis. No Pinecone. No extra infrastructure."

---

## Slide 8: Live Demo — RAG

Use the template's big slide title layout.

Large text: "DEMO"
Subtitle: "Hybrid Memory RAG — live on ScyllaDB Cloud"

Smaller notes at bottom:
- Phoenix LiveView frontend → FastAPI backend → ScyllaDB Cloud
- Ollama embeddings (nomic-embed-text, 768 dimensions)
- Short-term: TTL | Long-term: embedding similarity | Documents: chunked + vector indexed

---

## Slide 9: Part 2 — Anomaly Detection

Use the template's section divider layout.

"Part 2: Anomaly Detection at Scale"
Subtitle: Three detection paths — from rules to vector search

---

## Slide 10: Pipeline Architecture

Use the template's content slide layout.

Header: "End-to-End Pipeline"

Show a horizontal flow (left to right):

IoT Devices → Kafka → Consumer → ScyllaDB → 3 Detection Paths → Dashboard

Label each stage:
- Kafka: streaming ingestion, 10s intervals
- Consumer: 60s aggregation windows, generates 384-dim embeddings via Ollama
- ScyllaDB: unified store — snapshots + profiles + anomaly events + vector index
- Detection: 3 parallel paths evaluate every snapshot independently
- Dashboard: real-time cards show which paths fired and why

---

## Slide 11: Three Detection Paths

Use the template's three-column or table layout. This is a key slide.

Header: "Three Paths, One Question: Is This Normal?"

Three columns styled as cards:

Path 1: Rules Engine
- Method: Z-score per metric — Z = |value − mean| / stddev
- Trigger: 4+ metrics with Z > 6.0
- ScyllaDB stores: metric stats in device_profiles
- Strength: Fast, interpretable
- Weakness: Only catches large deviations

Path 2: Embedding Similarity
- Method: Cosine similarity between snapshot embedding and profile centroid
- Trigger: similarity < 0.93
- ScyllaDB stores: centroid embedding in device_profiles
- Strength: Catches correlated multi-metric drift
- Weakness: Requires a profile to exist

Path 3: ScyllaDB Vector Search (ANN)
- Method: ANN nearest-neighbor query against historical snapshots
- Trigger: < 5 similar normal same-device snapshots
- ScyllaDB provides: vector index for ANN queries at scale
- Strength: Purely data-driven, no profile or rules needed
- Weakness: Needs sufficient historical data

Bottom callout: "Path 1 is what everyone builds first. Paths 2 and 3 are why you need vector search."

---

## Slide 12: Path 3 Deep Dive

Use the template's content slide layout with a vertical numbered flow.

Header: "Vector Search Does the Heavy Lifting"

Four steps:

1. STORE — Every snapshot's embedding is written to device_state_snapshots with a vector column

2. QUERY — SELECT ... ORDER BY embedding ANN OF ? LIMIT 100
   ScyllaDB vector index, global scan across all devices

3. POST-FILTER — In application code, keep only neighbors that are:
   Same device_id + is_anomalous = false + cosine similarity ≥ 0.75

4. DECIDE — If fewer than 5 similar normal snapshots from this device → ANOMALY

Side callout in accent color: "No rules to write. No thresholds to tune per device. The data tells you what's normal."

---

## Slide 13: What to Watch For

Use the template's two-column or two-row layout.

Header: "What You're About to See"

Scenario 1 — Sensor Drift (+15°F):
- Path 1 (Rules): CLEAR — individual metrics stay within Z-score bounds
- Path 2 (Similarity): TRIGGERED — embedding shifts away from centroid
- Path 3 (Vector Search): TRIGGERED — no similar normal snapshots found
- Key point: "Rules missed it. Vector search caught it."

Scenario 2 — Compressor Failure:
- Path 1 (Rules): TRIGGERED — multiple metrics blow past Z > 6.0
- Path 2 (Similarity): TRIGGERED — massive centroid deviation
- Path 3 (Vector Search): TRIGGERED — completely novel pattern
- Key point: "Everything lights up. This is the obvious case."

Bottom callout: "The value of vector search is Scenario 1 — the subtle anomalies that rules can't catch."

---

## Slide 14: Live Demo — Anomaly Detection

Use the template's big slide title layout.

Large text: "DEMO"
Subtitle: "3-Path Anomaly Detection — live on ScyllaDB Cloud"

Smaller notes at bottom:
- Real-time Dash dashboard with detection path cards
- Kafka producer simulating HVAC equipment (RTU-001)
- Ollama embeddings (all-minilm:l6-v2, 384 dimensions)
- Inject anomalies live, watch the three paths respond differently

---

## Slide 15: Why ScyllaDB

Use the template's two-column layout or four-quadrant layout.

Header: "One Database. No Compromises."

Four items:

Sub-10ms Queries — Consistent low-latency performance at scale, even under heavy load

Millions of Writes/Sec — Extreme throughput capability on minimal hardware footprint

Unified Store — Vector search + time series + key-value + TTL in one database

No Extra Systems — Eliminate Redis, Pinecone, and complex caching layers

---

## Slide 16: Takeaways

Use the template's content slide layout with large text.

Header: "Vectors Are a Data Primitive"

Three points:

1. RAG doesn't need 5 systems — short-term, long-term, and document memory in one ScyllaDB cluster

2. Rules engines break at scale — vector similarity catches what rigid thresholds miss

3. ScyllaDB is the unified store — vectors, time series, and operational data with sub-10ms queries

---

## Slide 17: Thank You

Use the template's closing / "Stay in Touch" slide layout.

"Thank You — Questions?"

Tyler Denton
Senior Solutions Architect, ScyllaDB

github.com/tylerdenton
linkedin.com/in/tylerdenton
@tyler_db
