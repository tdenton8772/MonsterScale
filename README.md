# MonsterScale

Two live demos for [Monster Scale Summit 2026](https://monsterscalesummit.com) showing ScyllaDB as a unified data layer — vector search, time series, key-value, and TTL in one database. No Redis. No Pinecone. No extra infrastructure.

**Talk:** *Vector Search in Action — Beyond Chatbots, Similarity at Scale*
**Speaker:** Tyler Denton, Senior Solutions Architect, ScyllaDB

## The Two Demos

### 1. IoT Anomaly Detection (`anomaly_detection/`)

Real-time HVAC monitoring pipeline with three detection paths that show why vector search catches what rules miss.

| Path | Method | ScyllaDB Role |
|------|--------|---------------|
| **Path 1 — Rules** | Z-score per metric (Z > 6.0, 4+ metrics) | Stores metric stats in `device_profiles` |
| **Path 2 — Embedding Similarity** | Cosine similarity to profile centroid (< 0.93) | Stores centroid embedding in `device_profiles` |
| **Path 3 — Vector Search (ANN)** | Nearest-neighbor query against historical snapshots | Vector index enables ANN queries at scale |

**Pipeline:** IoT Devices → Kafka → Consumer (generates 384-dim embeddings via Ollama) → ScyllaDB Cloud → 3 Detection Paths → Dash Dashboard

**Key insight:** Inject a subtle sensor drift (+15F) — Path 1 (rules) stays clear, but Paths 2 and 3 catch it. That's the demo moment.

### 2. RAG with Hybrid Memory (`rag/`)

Chatbot with three memory layers in a single ScyllaDB cluster, replacing the typical Redis + Pinecone + Postgres stack.

| Memory Layer | How It Works | ScyllaDB Feature |
|-------------|--------------|------------------|
| **Short-Term** | Last 5 messages per session | TTL table (auto-expires) |
| **Long-Term** | Conversation embeddings retrieved by similarity | ANN vector index |
| **Documents** | Uploaded docs chunked and embedded | ANN vector index |

**Stack:** Phoenix LiveView frontend → FastAPI backend → ScyllaDB Cloud, with Ollama embeddings (nomic-embed-text, 768 dimensions)

## Prerequisites

- **Docker Desktop** — runs Kafka, Zookeeper, Producer, Consumer, and Detectors
- **Ollama** — local embeddings (`all-minilm:l6-v2` for IoT, `nomic-embed-text` for RAG)
- **Python 3.11+** — dashboard, RAG backend
- **Elixir/Erlang** — RAG frontend (Phoenix LiveView)
- **cloudflared** — Cloudflare tunnels for remote access (optional)
- **ScyllaDB Cloud** — connection credentials in `.env` files

## Quick Start

```bash
# Start everything (Ollama, IoT pipeline, RAG demo, tunnels)
./monsterscale start

# Start individual demos
./monsterscale start iot
./monsterscale start rag

# Check all services
./monsterscale status

# Stop everything
./monsterscale stop
```

The `monsterscale` script handles: starting Ollama and pulling models, Docker Compose for the IoT pipeline (Kafka + producer + consumer + detectors), the Dash dashboard, the RAG backend/frontend, Cloudflare tunnels, and a tunnel watchdog that auto-restarts dead tunnels.

## Services & Ports

| Service | Port | Demo |
|---------|------|------|
| IoT Dashboard (Dash) | [localhost:8050](http://localhost:8050) | IoT |
| Phoenix Frontend | [localhost:4000](http://localhost:4000) | RAG |
| FastAPI Backend | [localhost:8000](http://localhost:8000/docs) | RAG |
| Ollama | [localhost:11434](http://localhost:11434) | Both |
| Kafka | localhost:9092 | IoT |
| Zookeeper | localhost:2181 | IoT |
| Producer API | localhost:8051 | IoT |

## Docker Services (IoT Pipeline)

All pipeline components run in Docker with `restart: unless-stopped`:

| Container | Role |
|-----------|------|
| `zookeeper` | Kafka coordination |
| `kafka` | Message streaming (10s intervals) |
| `iot-producer` | HVAC device simulator → Kafka |
| `iot-consumer` | Kafka → embeddings (Ollama) → ScyllaDB |
| `iot-detector-paths12` | Anomaly detection: rules + embedding similarity |
| `iot-detector-path3` | Anomaly detection: vector search (ANN) |

## Cloudflare Tunnels

Tunnels expose local services for remote demo access via `trycloudflare.com` URLs.

```bash
dashboard-tunnel start|stop|status   # Port 8050
rag-tunnel start|stop|status         # Port 4000
ollama-tunnel start|stop|status      # Port 11434
tunnel-watchdog start|stop|status    # Auto-restarts dead tunnels every 30s
```

Tunnel scripts live in `~/.local/bin/`. The watchdog monitors all tunnels and restarts any that die. Logs at `~/.tunnel_watchdog.log`.

## Project Structure

```
MonsterScale/
├── monsterscale                    # Master control script
├── README.md
│
├── anomaly_detection/                  # IoT Anomaly Detection Demo
│   ├── docker-compose.yml          # Kafka + pipeline + detectors
│   ├── Dockerfile.pipeline         # Shared image for all Python services
│   ├── .env                        # ScyllaDB Cloud credentials
│   ├── pipeline/
│   │   ├── kafka_producer.py       # Device simulator → Kafka
│   │   ├── kafka_consumer.py       # Kafka → embeddings → ScyllaDB
│   │   ├── detect_anomalies.py     # Paths 1+2 (rules + similarity)
│   │   ├── detect_anomalies_vector_search.py  # Path 3 (ANN)
│   │   ├── build_profiles.py       # Build device behavior profiles
│   │   ├── fleet_config.json       # Device fleet definition
│   │   └── requirements.txt
│   ├── dashboard/
│   │   ├── app.py                  # Dash dashboard (detection cards, charts)
│   │   └── start_dashboard.sh
│   ├── iot_simulator/
│   │   └── iot_simulator.py        # Stateful HVAC metrics simulator
│   ├── scylladb_setup/
│   │   └── create_iot_schema.py    # Schema creation
│   └── docs/                       # Detection path documentation
│
├── rag/                # RAG Hybrid Memory Demo
│   ├── start.sh / stop.sh / status.sh
│   ├── .env                        # ScyllaDB + LLM credentials
│   ├── backend/
│   │   ├── api/
│   │   │   ├── main.py             # FastAPI app
│   │   │   ├── chat.py             # Chat endpoint + context assembly
│   │   │   └── ingest.py           # Document upload + chunking
│   │   ├── services/
│   │   │   ├── memory.py           # Hybrid memory (short/long/doc)
│   │   │   ├── llm.py              # LLM integration (Claude, GPT, Ollama)
│   │   │   └── chunking.py         # Document chunking for embeddings
│   │   └── core/
│   │       ├── scylla.py           # ScyllaDB connection + schema
│   │       └── embeddings.py       # Embedding service
│   └── frontend/
│       └── lib/frontend_web/
│           └── live/chat_live.ex   # Phoenix LiveView chat UI
│
└── slides/
    └── gemspark_prompt.md          # GemSpark prompt for slide generation
```

## Environment Setup

Both demos connect to ScyllaDB Cloud. Credentials are in `.env` files:

- `anomaly_detection/.env` — `SCYLLA_HOSTS`, `SCYLLA_PORT`, `SCYLLA_USERNAME`, `SCYLLA_PASSWORD`, `SCYLLA_KEYSPACE`
- `rag/.env` — `SCYLLADB_HOSTS`, `SCYLLADB_PORT`, plus LLM provider config

See `.env.example` in each directory for the full list of variables.
