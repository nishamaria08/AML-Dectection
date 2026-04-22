package com.aml.flink.function;

import com.aml.flink.detection.CircularFlowDetector;
import com.aml.flink.detection.FanOutFanInDetector;
import com.aml.flink.detection.PatternDetector;
import com.aml.flink.detection.RapidChainingDetector;
import com.aml.flink.graph.Neo4jGraphWriter;
import com.aml.flink.model.Alert;
import com.aml.flink.model.Transaction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Optional;

/**
 * Core Flink operator for the AML detection pipeline.
 *
 * <p>Keyed by {@code sourceAccount}, so all transactions originating
 * from the same account are processed by the same task instance. This
 * provides natural affinity for per-account analysis without requiring
 * distributed locking.
 *
 * <h3>Processing logic per element</h3>
 * <ol>
 *   <li>Write the transaction into Neo4j as a directed edge, building
 *       up the global money-flow graph incrementally.</li>
 *   <li>Invoke each {@link PatternDetector} in sequence. Each runs a
 *       bounded Cypher query against the live Neo4j graph.</li>
 *   <li>Emit any detected {@link Alert} objects downstream to the
 *       Kafka alert sink.</li>
 * </ol>
 *
 * <h3>Lifecycle</h3>
 * The Neo4j {@link Driver} is heavyweight and long-lived — it manages
 * a connection pool internally. It is initialised once in {@link #open}
 * and closed in {@link #close}, following Flink's {@code RichFunction}
 * contract. Connection details are passed as constructor arguments so
 * the class remains serialisable (strings are serialisable; drivers are not).
 */
public class AmlProcessFunction
        extends KeyedProcessFunction<String, Transaction, Alert> {

    private static final Logger log = LoggerFactory.getLogger(AmlProcessFunction.class);

    // Serialisable config — safe to ship across the network to TaskManagers
    private final String neo4jUri;
    private final String neo4jUsername;
    private final String neo4jPassword;

    // Initialised in open(); transient so Flink does not attempt to serialise them
    private transient Driver          driver;
    private transient Neo4jGraphWriter graphWriter;
    private transient List<PatternDetector> detectors;

    public AmlProcessFunction(String neo4jUri,
                              String neo4jUsername,
                              String neo4jPassword) {
        this.neo4jUri      = neo4jUri;
        this.neo4jUsername = neo4jUsername;
        this.neo4jPassword = neo4jPassword;
    }

    // ---------------------------------------------------------------
    // Lifecycle
    // ---------------------------------------------------------------

    @Override
    public void open(OpenContext openContext) {
        log.info("Connecting to Neo4j at {}", neo4jUri);
        driver = GraphDatabase.driver(neo4jUri,
                AuthTokens.basic(neo4jUsername, neo4jPassword));
        driver.verifyConnectivity();
        log.info("Neo4j connection established.");

        graphWriter = new Neo4jGraphWriter(driver);
        graphWriter.ensureSchema();

        detectors = List.of(
                new CircularFlowDetector(),
                new FanOutFanInDetector(),
                new RapidChainingDetector()
        );

        log.info("AmlProcessFunction initialised with {} detectors.", detectors.size());
    }

    @Override
    public void close() {
        if (driver != null) {
            driver.close();
            log.info("Neo4j driver closed.");
        }
    }

    // ---------------------------------------------------------------
    // Stream processing
    // ---------------------------------------------------------------

    @Override
    public void processElement(Transaction transaction,
                               Context context,
                               Collector<Alert> out) {

        // Step 1: persist the edge — this is what grows the graph over time
        graphWriter.write(transaction);

        // Step 2: run every detector against the updated graph
        for (PatternDetector detector : detectors) {
            try {
                Optional<Alert> alert = detector.detect(transaction, driver);
                alert.ifPresent(a -> {
                    log.warn("ALERT fired by {}: {}", detector.name(), a);
                    out.collect(a);
                });
            } catch (Exception e) {
                // A failing detector must not kill the pipeline.
                // Log the failure and continue to the next detector.
                log.error("Detector {} threw an exception on tx {}: {}",
                        detector.name(),
                        transaction.getTransactionId(),
                        e.getMessage());
            }
        }
    }
}
