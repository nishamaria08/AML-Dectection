package com.aml.flink.detection;

import com.aml.flink.model.Alert;
import com.aml.flink.model.Transaction;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Record;
import org.neo4j.driver.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Detects rapid chaining — funds moving through 5 or more distinct
 * accounts within a compressed time window.
 *
 * <h3>Pattern</h3>
 * Each individual hop appears to be a normal peer-to-peer transfer, but
 * when viewed as a sequence the chain reveals a coordinated layering
 * technique designed to obscure the original source of funds. The rapid
 * timing is what distinguishes a laundering chain from organic activity.
 *
 * <pre>
 * ACC-R1 → ACC-R2 → ACC-R3 → ACC-R4 → ACC-R5 → ACC-R6
 *  t=0s     t=3s     t=6s     t=9s    t=12s    t=15s
 * </pre>
 *
 * <h3>Detection strategy</h3>
 * Triggered on the destination account: after each transaction write we
 * ask Neo4j whether the destination is now at the end of a path of at
 * least 4 edges (5 nodes) where every edge was created within the last
 * 60 seconds. The path depth is bounded at 8 edges to prevent the
 * query from traversing unboundedly into a dense graph.
 *
 * <h3>Cypher</h3>
 * <pre>
 * MATCH path = (start:Account)-[:SENT_TO*4..8]->(end:Account {id: $destAccount})
 * WHERE ALL(r IN relationships(path) WHERE r.timestampMs > $windowStart)
 *   AND start <> end
 * RETURN [n IN nodes(path) | n.id]              AS chain,
 *        [r IN relationships(path) | r.amount]  AS amounts
 * LIMIT 1
 * </pre>
 */
public class RapidChainingDetector implements PatternDetector {

    private static final Logger log = LoggerFactory.getLogger(RapidChainingDetector.class);

    /** Detection window: 60 seconds. */
    private static final long WINDOW_MS = 60 * 1_000L;

    private static final String CYPHER = """
            MATCH path = (start:Account)-[:SENT_TO*4..8]->(end:Account {id: $destAccount})
            WHERE ALL(r IN relationships(path) WHERE r.timestampMs > $windowStart)
              AND start <> end
            RETURN [n IN nodes(path)             | n.id]     AS chain,
                   [r IN relationships(path) | r.amount]     AS amounts
            LIMIT 1
            """;

    @Override
    public Optional<Alert> detect(Transaction transaction, Driver driver) {
        long windowStart = System.currentTimeMillis() - WINDOW_MS;

        try (Session session = driver.session()) {
            var result = session.run(CYPHER, Map.of(
                    "destAccount", transaction.getDestinationAccount(),
                    "windowStart", windowStart
            ));

            if (!result.hasNext()) {
                return Optional.empty();
            }

            Record row = result.next();
            List<String> chain   = row.get("chain").asList(v -> v.asString());
            List<Double> amounts = row.get("amounts").asList(v -> v.asDouble());

            log.warn("[RAPID_CHAIN] Detected chain of {} hops ending at {}  tx={}",
                    chain.size(), transaction.getDestinationAccount(),
                    transaction.getTransactionId());

            return Optional.of(Alert.of(
                    UUID.randomUUID().toString(),
                    "RAPID_CHAIN",
                    chain,
                    amounts,
                    transaction.getTransactionId(),
                    WINDOW_MS,
                    transaction.getCurrency()
            ));

        } catch (Exception e) {
            log.error("[RAPID_CHAIN] Detection query failed: {}", e.getMessage());
            return Optional.empty();
        }
    }

    @Override
    public String name() {
        return "RapidChainingDetector";
    }
}
