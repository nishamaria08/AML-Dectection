package com.aml.flink.detection;

import com.aml.flink.model.Alert;
import com.aml.flink.model.Transaction;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Record;
import org.neo4j.driver.Session;
import org.neo4j.driver.Values;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Detects circular money flows of the form A → B → C → A.
 *
 * <h3>Pattern</h3>
 * Money is sent from an origin account, passes through one or more
 * intermediaries, and ultimately returns to the origin. This indicates
 * that the apparent "transfer" is synthetic — no real economic value
 * has moved, but the transaction record is used to justify the origin
 * of funds.
 *
 * <h3>Detection strategy</h3>
 * After writing each transaction, we query Neo4j for a 3-hop cycle
 * starting from the current source account. The query is constrained
 * to a 5-minute time window to reduce false positives from coincidental
 * patterns across unrelated time periods.
 *
 * <h3>Cypher</h3>
 * <pre>
 * MATCH (a:Account {id: $accountId})
 *       -[r1:SENT_TO]->(b:Account)
 *       -[r2:SENT_TO]->(c:Account)
 *       -[r3:SENT_TO]->(a)
 * WHERE r1.timestampMs > $windowStart
 *   AND r2.timestampMs > $windowStart
 *   AND r3.timestampMs > $windowStart
 *   AND id(b) <> id(a) AND id(c) <> id(a) AND id(b) <> id(c)
 * RETURN a.id, b.id, c.id, r1.amount, r2.amount, r3.amount
 * LIMIT 1
 * </pre>
 */
public class CircularFlowDetector implements PatternDetector {

    private static final Logger log = LoggerFactory.getLogger(CircularFlowDetector.class);

    /** Detection window: only consider transactions within the last 5 minutes. */
    private static final long WINDOW_MS = 5 * 60 * 1_000L;

    private static final String CYPHER = """
            MATCH (a:Account {id: $accountId})
                  -[r1:SENT_TO]->(b:Account)
                  -[r2:SENT_TO]->(c:Account)
                  -[r3:SENT_TO]->(a)
            WHERE r1.timestampMs > $windowStart
              AND r2.timestampMs > $windowStart
              AND r3.timestampMs > $windowStart
              AND id(b) <> id(a)
              AND id(c) <> id(a)
              AND id(b) <> id(c)
            RETURN a.id AS a, b.id AS b, c.id AS c,
                   r1.amount AS amt1, r2.amount AS amt2, r3.amount AS amt3
            LIMIT 1
            """;

    @Override
    public Optional<Alert> detect(Transaction transaction, Driver driver) {
        long windowStart = System.currentTimeMillis() - WINDOW_MS;

        try (Session session = driver.session()) {
            var result = session.run(CYPHER, Map.of(
                    "accountId",   transaction.getSourceAccount(),
                    "windowStart", windowStart
            ));

            if (!result.hasNext()) {
                return Optional.empty();
            }

            Record row = result.next();
            String a = row.get("a").asString();
            String b = row.get("b").asString();
            String c = row.get("c").asString();

            List<String> accounts = List.of(a, b, c, a);   // close the loop visually
            List<Double>  amounts = List.of(
                    row.get("amt1").asDouble(),
                    row.get("amt2").asDouble(),
                    row.get("amt3").asDouble()
            );

            log.warn("[CIRCULAR_FLOW] Detected cycle: {} → {} → {} → {}  tx={}",
                    a, b, c, a, transaction.getTransactionId());

            return Optional.of(Alert.of(
                    UUID.randomUUID().toString(),
                    "CIRCULAR_FLOW",
                    accounts,
                    amounts,
                    transaction.getTransactionId(),
                    WINDOW_MS,
                    transaction.getCurrency()
            ));

        } catch (Exception e) {
            log.error("[CIRCULAR_FLOW] Detection query failed: {}", e.getMessage());
            return Optional.empty();
        }
    }

    @Override
    public String name() {
        return "CircularFlowDetector";
    }
}
