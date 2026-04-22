package com.aml.producer.simulation;

import com.aml.producer.model.Transaction;
import com.aml.producer.service.TransactionPublisher;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.security.SecureRandom;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Drives the synthetic transaction stream.
 *
 * <p>Two scheduled tasks run concurrently:
 * <ol>
 *   <li><b>Organic traffic</b> — fires every
 *       {@code aml.simulation.interval-ms} milliseconds, picks two random
 *       accounts from the pool, and publishes a plausible transaction.
 *       This is the background noise that a real detection system must
 *       filter through.</li>
 *   <li><b>Pattern injection</b> — fires every
 *       {@code aml.simulation.pattern-interval-ms} milliseconds, cycling
 *       through the three AML patterns in round-robin order so each is
 *       exercised regularly during a demo run.</li>
 * </ol>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TransactionSimulator {

    private final TransactionPublisher publisher;
    private final PatternInjector patternInjector;

    @Value("${aml.simulation.interval-ms:800}")
    private long intervalMs;

    private final SecureRandom random = new SecureRandom();
    private final AtomicInteger patternCursor = new AtomicInteger(0);

    /**
     * Pool of "organic" account IDs that represent normal customers.
     * Sized large enough that random pairs rarely overlap with the
     * pattern-specific account IDs (ACC-C*, ACC-O*, ACC-M*, ACC-R*,
     * ACC-D*).
     */
    private static final List<String> ACCOUNT_POOL = List.of(
            "ACC-001", "ACC-002", "ACC-003", "ACC-004", "ACC-005",
            "ACC-006", "ACC-007", "ACC-008", "ACC-009", "ACC-010",
            "ACC-011", "ACC-012", "ACC-013", "ACC-014", "ACC-015",
            "ACC-016", "ACC-017", "ACC-018", "ACC-019", "ACC-020"
    );

    private static final String[] CURRENCIES = {"GBP", "EUR", "USD"};

    @PostConstruct
    public void init() {
        log.info("TransactionSimulator started — organic interval {}ms", intervalMs);
    }

    // ---------------------------------------------------------------
    // Organic traffic
    // ---------------------------------------------------------------

    /**
     * Emits a single organic transaction on the fixed-rate schedule.
     * Source and destination are chosen at random from the account pool;
     * self-transfers are discarded and retried implicitly on the next tick.
     */
    @Scheduled(fixedRateString = "${aml.simulation.interval-ms:800}")
    public void emitOrganicTransaction() {
        String src = randomAccount();
        String dst = randomAccount();
        if (src.equals(dst)) return;

        Transaction tx = Transaction.of(
                UUID.randomUUID().toString(),
                src,
                dst,
                randomAmount(),
                randomCurrency()
        );

        publisher.publish(tx);
    }

    // ---------------------------------------------------------------
    // Pattern injection
    // ---------------------------------------------------------------

    /**
     * Injects one AML pattern every 30 seconds, cycling through all
     * three pattern types so each is demonstrated repeatedly during a run.
     */
    @Scheduled(fixedRateString = "${aml.simulation.pattern-interval-ms:30000}",
               initialDelayString = "${aml.simulation.pattern-initial-delay-ms:15000}")
    public void injectPattern() {
        int index = patternCursor.getAndIncrement() % 3;
        switch (index) {
            case 0 -> patternInjector.injectCircularFlow();
            case 1 -> patternInjector.injectFanOutFanIn();
            case 2 -> patternInjector.injectRapidChain();
        }
    }

    // ---------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------

    private String randomAccount() {
        return ACCOUNT_POOL.get(random.nextInt(ACCOUNT_POOL.size()));
    }

    private double randomAmount() {
        // Realistic retail banking range: £10 – £9,999
        return Math.round((10 + random.nextDouble() * 9_989) * 100.0) / 100.0;
    }

    private String randomCurrency() {
        return CURRENCIES[random.nextInt(CURRENCIES.length)];
    }
}
