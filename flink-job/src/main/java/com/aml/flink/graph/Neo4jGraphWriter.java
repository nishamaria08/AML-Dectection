package com.aml.flink.graph;

import com.aml.flink.model.Transaction;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Writes financial transactions into the Neo4j graph as directed edges.
 *
 * <h3>Graph model</h3>
 * <ul>
 *   <li>Each unique account ID is represented as an {@code :Account} node
 *       with a single property: {@code id}.</li>
 *   <li>Each transaction is a {@code :SENT_TO} directed relationship from
 *       the source account node to the destination account node, carrying
 *       {@code transactionId}, {@code amount}, {@code currency}, and
 *       {@code timestampMs} as relationship properties.</li>
 * </ul>
 *
 * <h3>Idempotency</h3>
 * Account nodes are created with {@code MERGE} so repeated writes of the
 * same account ID produce a single node. Relationships are created with
 * {@code CREATE} — each transaction produces its own relationship even if
 * the same account pair has transacted before. This is correct: two
 * separate transfers between the same pair are two separate edges.
 *
 * <p>This class is not thread-safe by itself, but the Neo4j {@link Driver}
 * it wraps is — and Flink's parallel task model means each task instance
 * owns one {@code Neo4jGraphWriter}, so concurrent access to a single
 * instance does not occur.
 */
public class Neo4jGraphWriter {

    private static final Logger log = LoggerFactory.getLogger(Neo4jGraphWriter.class);

    private final Driver driver;

    private static final String WRITE_CYPHER = """
            MERGE (src:Account {id: $src})
            MERGE (dst:Account {id: $dst})
            CREATE (src)-[:SENT_TO {
                transactionId : $txId,
                amount        : $amount,
                currency      : $currency,
                timestampMs   : $ts
            }]->(dst)
            """;

    private static final String SCHEMA_CYPHER =
            "CREATE CONSTRAINT account_id IF NOT EXISTS " +
            "FOR (a:Account) REQUIRE a.id IS UNIQUE";

    public Neo4jGraphWriter(Driver driver) {
        this.driver = driver;
    }

    /**
     * Ensures the uniqueness constraint on {@code Account.id} exists.
     * Safe to call multiple times — Neo4j's {@code IF NOT EXISTS} guard
     * makes this idempotent.
     *
     * <p>Should be called once during {@code open()} before any writes.
     */
    public void ensureSchema() {
        try (Session session = driver.session()) {
            session.run(SCHEMA_CYPHER);
            log.info("Neo4j schema constraint verified.");
        }
    }

    /**
     * Persists a single transaction as a directed edge in the graph.
     *
     * @param transaction the transaction to write; must not be {@code null}
     */
    public void write(Transaction transaction) {
        try (Session session = driver.session()) {
            session.run(WRITE_CYPHER, Map.of(
                    "src",      transaction.getSourceAccount(),
                    "dst",      transaction.getDestinationAccount(),
                    "txId",     transaction.getTransactionId(),
                    "amount",   transaction.getAmount(),
                    "currency", transaction.getCurrency(),
                    "ts",       transaction.getTimestampMs()
            ));
            log.debug("Wrote edge: {} → {} £{}",
                    transaction.getSourceAccount(),
                    transaction.getDestinationAccount(),
                    transaction.getAmount());
        } catch (Exception e) {
            log.error("Failed to write transaction {} to Neo4j: {}",
                    transaction.getTransactionId(), e.getMessage());
            // Re-throw so Flink can apply its restart strategy
            throw e;
        }
    }
}
