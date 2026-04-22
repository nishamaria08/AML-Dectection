package com.aml.flink.detection;

import com.aml.flink.model.Alert;
import com.aml.flink.model.Transaction;
import org.neo4j.driver.Driver;

import java.util.Optional;

/**
 * Strategy interface for AML pattern detectors.
 *
 * <p>Each implementation encapsulates one graph pattern expressed as a
 * Neo4j Cypher query. Detection is triggered after every transaction
 * write, so implementations must be efficient — queries are time-bounded
 * and use indexed lookups.
 *
 * <p>Implementations are stateless; all state lives in the Neo4j graph.
 * This makes them trivially testable and thread-safe.
 */
public interface PatternDetector {

    /**
     * Attempts to detect this detector's pattern in the live graph,
     * given the transaction that was just written.
     *
     * @param transaction the transaction that triggered this detection round
     * @param driver      a live Neo4j driver; the implementation opens its
     *                    own session and is responsible for closing it
     * @return an {@link Alert} if the pattern is present in the graph,
     *         or {@link Optional#empty()} if no match was found
     */
    Optional<Alert> detect(Transaction transaction, Driver driver);

    /**
     * Human-readable name for this detector, used in logs.
     */
    String name();
}
