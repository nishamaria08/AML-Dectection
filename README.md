# AML Graph Detection System

A real-time anti-money laundering detection system that models financial transactions as a live graph and detects suspicious patterns as they form — before batch analysis would ever see them.

## Architecture

```
┌─────────────┐    transactions     ┌─────────────────────────────────────────────┐    aml-alerts    ┌───────────────┐
│  Producer   │ ─────────────────▶  │              Flink Job                      │ ───────────────▶ │ Alert Service │
│ Spring Boot │                     │  - Writes edges to Neo4j                    │                  │  Spring Boot  │
│             │                     │  - CircularFlowDetector  (Cypher)           │                  │               │
│ Simulates   │                     │  - FanOutFanInDetector   (Cypher)           │                  │  Calls LLM    │
│ organic +   │                     │  - RapidChainingDetector (Cypher)           │                  │  API, logs    │
│ pattern tx  │                     │                                             │                  │  plain-English│
└─────────────┘                     └─────────────────────────────────────────────┘                  │  explanation  │
                                                        │                                            └───────────────┘
                                                        ▼
                                               ┌─────────────┐
                                               │    Neo4j    │
                                               │  Graph DB   │
                                               │  Accounts   │
                                               │  as nodes,  │
                                               │  transfers  │
                                               │  as edges   │
                                               └─────────────┘
```

## Detected Patterns

| Pattern | Description | Detection Method |
|---|---|---|
| **Circular Flow** | A → B → C → A — money returns to origin | 3-hop cycle Cypher query within 5-minute window |
| **Fan-Out / Fan-In** | One origin sprays to many mules, all converge on one destination (smurfing) | Diamond pattern Cypher query within 10-minute window |
| **Rapid Chaining** | Funds hop through 5+ accounts within 60 seconds | Variable-length path Cypher query |

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (v4.x or later)
- 8 GB RAM allocated to Docker (the stack runs Kafka, Flink, and Neo4j concurrently)
- An Anthropic API key for LLM-generated alert explanations (optional — the system degrades gracefully without one)

## Running

### With LLM explanations

```bash
ANTHROPIC_API_KEY=sk-ant-... docker compose up --build
```

### Without LLM explanations (detection still works)

```bash
docker compose up --build
```

The first run takes several minutes to build all three Java services. Subsequent runs use Docker's layer cache and start in seconds.

## Observing the System

Once running, three interfaces give you visibility into the pipeline:

### Console logs — pattern alerts

```bash
docker compose logs -f alert-service
```

When a pattern is detected, you will see a formatted alert like:

```
╔══════════════════════════════════════════════════════════════╗
  AML ALERT — CIRCULAR_FLOW
  Accounts : [ACC-C1, ACC-C2, ACC-C3, ACC-C1]
  Alert ID : 3f2a1b4c-...
╠══════════════════════════════════════════════════════════════╣
  A circular money flow has been detected involving accounts ACC-C1,
  ACC-C2, and ACC-C3. Funds of £4,200 were transferred from ACC-C1 to
  ACC-C2, then £4,050 from ACC-C2 to ACC-C3, and finally £3,900 from
  ACC-C3 back to ACC-C1, completing the loop within 12 seconds...
╚══════════════════════════════════════════════════════════════╝
```

### Neo4j Browser — live graph

Open [http://localhost:7474](http://localhost:7474) in your browser.

- Username: `neo4j`
- Password: `password`

Useful Cypher queries:

```cypher
// See all accounts and transactions
MATCH (a:Account)-[r:SENT_TO]->(b:Account) RETURN a, r, b LIMIT 100

// Find circular flows manually
MATCH p=(a:Account)-[:SENT_TO*3]->(a) RETURN p

// Count transactions per account
MATCH (a:Account)-[r:SENT_TO]->() RETURN a.id, count(r) AS outbound ORDER BY outbound DESC
```

### Flink Web UI — job monitoring

Open [http://localhost:8081](http://localhost:8081) to see the running job, throughput metrics, and task slot allocation.

## Project Structure

```
aml-detection/
├── docker-compose.yml          — full stack orchestration
├── README.md
│
├── producer/                   — Spring Boot; simulates transaction stream
│   ├── simulation/
│   │   ├── TransactionSimulator.java   — organic background traffic
│   │   └── PatternInjector.java        — seeds AML patterns every 30s
│   └── service/
│       └── TransactionPublisher.java
│
├── flink-job/                  — Plain Java fat JAR; stream processing + detection
│   ├── AmlFlinkJob.java                — pipeline entry point
│   ├── function/
│   │   └── AmlProcessFunction.java     — KeyedProcessFunction: write → detect → emit
│   ├── graph/
│   │   └── Neo4jGraphWriter.java       — MERGE nodes, CREATE edges
│   └── detection/
│       ├── PatternDetector.java        — strategy interface
│       ├── CircularFlowDetector.java
│       ├── FanOutFanInDetector.java
│       └── RapidChainingDetector.java
│
└── alert-service/              — Spring Boot; LLM explanation layer
    ├── consumer/
    │   └── AlertConsumer.java          — @KafkaListener
    └── llm/
        ├── PromptBuilder.java          — pattern-specific prompt construction
        └── LlmClient.java             — Java HttpClient → Anthropic API
```


## Stopping

```bash
docker compose down
```

To also remove the Neo4j graph data volume (start completely fresh):

```bash
docker compose down -v
```
