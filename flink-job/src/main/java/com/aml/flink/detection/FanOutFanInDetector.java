package com.aml.flink.detection;

import com.aml.flink.model.Alert;
import com.aml.flink.model.Transaction;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Record;
import org.neo4j.driver.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Detects fan-out / fan-in patterns (structuring, or "smurfing").
 *
 * <h3>Pattern</h3>
 * A single origin account distributes funds to multiple intermediary
 * accounts (fan-out), each of which then consolidates their portion
 * to a single destination account (fan-in). The intermediary layer
 * exists purely to fragment a large transaction into amounts that
 * individually fall below detection thresholds.
 *
 * <pre>
 *          Origin
 *         /  |  \
 *        M1  M2  M3  ...
 *         \  |  /
 *        Destination
 * </pre>
 *
 * <h3>Detection strategy</h3>
 * Triggered on the receiving side: after each transaction that lands
 * at a destination account, we query whether that destination is now
 * receiving converging funds from 3 or more accounts that all
 * received their funds from the same single origin — all within a
 * 10-minute window.
 *
 * <h3>Cypher</h3>
 * <pre>
 * MATCH (origin:Account)-[r1:SENT_TO]->(intermediary:Account)
 *             -[r2:SENT_TO]->(dest:Account {id: $destAccount})
 * WHERE r1.timestampMs > $windowStart
 *   AND r2.timestampMs > $windowStart
 * WITH origin, dest,
 *      collect(DISTINCT intermediary.id) AS mules,
 *      collect(r2.amount)                AS amounts
 * WHERE size(mules) >= 3
 * RETURN origin.id, dest.id, mules, amounts
 * ORDER BY size(mules) DESC
 * LIMIT 1
 * </pre>
 */
public class FanOutFanInDetector implements PatternDetector {

    private static final Logger log = LoggerFactory.getLogger(FanOutFanInDetector.class);

    /** Detection window: 10 minutes. */
    private static final long WINDOW_MS = 10 * 60 * 1_000L;

    /** Minimum number of intermediary (mule) accounts to trigger. */
    private static final int MIN_MULES = 3;

    private static final String CYPHER = """
            MATCH (origin:Account)-[r1:SENT_TO]->(intermediary:Account)
                        -[r2:SENT_TO]->(dest:Account {id: $destAccount})
            WHERE r1.timestampMs > $windowStart
              AND r2.timestampMs > $windowStart
            WITH origin, dest,
                 collect(DISTINCT intermediary.id) AS mules,
                 collect(r2.amount)                AS amounts
            WHERE size(mules) >= $minMules
            RETURN origin.id AS origin,
                   dest.id   AS destination,
                   mules, amounts
            ORDER BY size(mules) DESC
            LIMIT 1
            """;

    @Override
    public Optional<Alert> detect(Transaction transaction, Driver driver) {
        long windowStart = System.currentTimeMillis() - WINDOW_MS;

        try (Session session = driver.session()) {
            var result = session.run(CYPHER, Map.of(
                    "destAccount", transaction.getDestinationAccount(),
                    "windowStart", windowStart,
                    "minMules",    MIN_MULES
            ));

            if (!result.hasNext()) {
                return Optional.empty();
            }

            Record row = result.next();
            String       origin      = row.get("origin").asString();
            String       destination = row.get("destination").asString();
            List<String> mules       = row.get("mules").asList(v -> v.asString());
            List<Double> amounts     = row.get("amounts").asList(v -> v.asDouble());

            // Build the account list: origin → mules... → destination
            List<String> involvedAccounts = new ArrayList<>();
            involvedAccounts.add(origin);
            involvedAccounts.addAll(mules);
            involvedAccounts.add(destination);

            log.warn("[FAN_OUT_FAN_IN] Detected smurfing: origin={}, mules={}, dest={}, tx={}",
                    origin, mules, destination, transaction.getTransactionId());

            return Optional.of(Alert.of(
                    UUID.randomUUID().toString(),
                    "FAN_OUT_FAN_IN",
                    involvedAccounts,
                    amounts,
                    transaction.getTransactionId(),
                    WINDOW_MS,
                    transaction.getCurrency()
            ));

        } catch (Exception e) {
            log.error("[FAN_OUT_FAN_IN] Detection query failed: {}", e.getMessage());
            return Optional.empty();
        }
    }

    @Override
    public String name() {
        return "FanOutFanInDetector";
    }
}
