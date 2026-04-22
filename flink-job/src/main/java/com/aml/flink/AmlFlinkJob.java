package com.aml.flink;

import com.aml.flink.function.AmlProcessFunction;
import com.aml.flink.model.Alert;
import com.aml.flink.model.Transaction;
import com.aml.flink.serialization.AlertSerializer;
import com.aml.flink.serialization.TransactionDeserializer;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point for the AML pattern detection Flink job.
 *
 * <h3>Pipeline</h3>
 * <pre>
 * Kafka (transactions)
 *       │
 *       ▼  TransactionDeserializer
 * DataStream&lt;Transaction&gt;
 *       │
 *       ▼  keyBy(sourceAccount)
 * KeyedStream&lt;Transaction, String&gt;
 *       │
 *       ▼  AmlProcessFunction
 *            ├─ Neo4jGraphWriter.write()   — persists edge to graph
 *            ├─ CircularFlowDetector       — 3-hop cycle query
 *            ├─ FanOutFanInDetector        — diamond pattern query
 *            └─ RapidChainingDetector      — 5+ hop chain query
 * DataStream&lt;Alert&gt;
 *       │
 *       ▼  AlertSerializer
 * Kafka (aml-alerts)
 * </pre>
 *
 * <h3>Configuration</h3>
 * All external service coordinates are read from environment variables
 * so they can be injected by Docker Compose without rebuilding the JAR:
 * <ul>
 *   <li>{@code KAFKA_BOOTSTRAP_SERVERS} — default {@code localhost:9092}</li>
 *   <li>{@code NEO4J_URI}               — default {@code bolt://localhost:7687}</li>
 *   <li>{@code NEO4J_USERNAME}          — default {@code neo4j}</li>
 *   <li>{@code NEO4J_PASSWORD}          — default {@code password}</li>
 * </ul>
 */
public class AmlFlinkJob {

    private static final Logger log = LoggerFactory.getLogger(AmlFlinkJob.class);

    private static final String TOPIC_TRANSACTIONS = "transactions";
    private static final String TOPIC_ALERTS       = "aml-alerts";
    private static final String CONSUMER_GROUP     = "aml-flink-detector";

    public static void main(String[] args) throws Exception {

        // ── Configuration from environment ────────────────────────────────
        String kafkaServers  = "kafka:9092";
        String neo4jUri      = "bolt://neo4j:7687";
        String neo4jUser     = "neo4j";
        String neo4jPassword = "password";

        log.info("Starting AML Flink Job");
        log.info("  Kafka:  {}", kafkaServers);
        log.info("  Neo4j:  {}", neo4jUri);

        // ── Flink environment ──────────────────────────────────────────────
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        // Parallelism of 1 keeps the PoC deterministic and avoids concurrent
        // Neo4j writes from multiple task slots racing on graph state.
        // In a production system this would be tuned per-operator.
        env.setParallelism(1);

        // Enable checkpointing every 30 seconds for fault tolerance
        env.enableCheckpointing(30_000);

        // ── Kafka source ───────────────────────────────────────────────────
        KafkaSource<Transaction> transactionSource = KafkaSource.<Transaction>builder()
                .setBootstrapServers(kafkaServers)
                .setTopics(TOPIC_TRANSACTIONS)
                .setGroupId(CONSUMER_GROUP)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new TransactionDeserializer())
                .build();

        // ── Kafka sink ─────────────────────────────────────────────────────
        KafkaSink<Alert> alertSink = KafkaSink.<Alert>builder()
                .setBootstrapServers(kafkaServers)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.<Alert>builder()
                                .setTopic(TOPIC_ALERTS)
                                // Key alerts by pattern type so all alerts of the
                                // same category land on the same partition — useful
                                // for downstream partitioned consumers
                                .setKeySerializationSchema(
                                        alert -> alert.getPatternType().getBytes())
                                .setValueSerializationSchema(new AlertSerializer())
                                .build()
                )
                .build();

        // ── Pipeline assembly ──────────────────────────────────────────────
        DataStream<Transaction> transactions = env
                .fromSource(transactionSource,
                        WatermarkStrategy.noWatermarks(),
                        "Kafka Transaction Source")
                // Drop any records that failed to deserialise
                .filter(tx -> tx != null);

        DataStream<Alert> alerts = transactions
                .keyBy(Transaction::getSourceAccount)
                .process(new AmlProcessFunction(neo4jUri, neo4jUser, neo4jPassword))
                .name("AML Pattern Detector");

        alerts.sinkTo(alertSink).name("Kafka Alert Sink");

        // ── Execute ────────────────────────────────────────────────────────
        env.execute("AML Graph Pattern Detection");
    }

    // ---------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------

    private static String env(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value != null && !value.isBlank()) ? value : defaultValue;
    }
}
