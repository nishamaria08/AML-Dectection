package com.aml.producer.simulation;

import com.aml.producer.model.Transaction;
import com.aml.producer.service.TransactionPublisher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Injects synthetic AML patterns into the transaction stream at controlled
 * intervals. Each pattern is published as a timed sequence of legs with
 * realistic inter-leg delays so the Flink job receives them as a natural
 * stream rather than a burst.
 *
 * <p>Three patterns are injected:
 * <ul>
 *   <li><b>Circular flow</b> — A → B → C → A completes a money loop.</li>
 *   <li><b>Fan-out / fan-in (smurfing)</b> — one origin sprays to five
 *       intermediaries, all of whom forward to a single destination.</li>
 *   <li><b>Rapid chaining</b> — funds hop through six accounts within a
 *       30-second window to layer the origin.</li>
 * </ul>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PatternInjector {

    private final TransactionPublisher publisher;

    /**
     * Dedicated scheduler so pattern leg timing is independent of the
     * main simulation scheduler.
     */
    private final ScheduledExecutorService scheduler =
            Executors.newScheduledThreadPool(4);

    // ---------------------------------------------------------------
    // Public injection methods — called by TransactionSimulator
    // ---------------------------------------------------------------

    /**
     * Publishes a three-leg circular flow: ACC-C1 → ACC-C2 → ACC-C3 → ACC-C1.
     * Each leg is spaced 4 seconds apart to appear as organic traffic.
     */
    public void injectCircularFlow() {
        log.info("[PATTERN] Injecting CIRCULAR_FLOW");

        String a = "ACC-C1";
        String b = "ACC-C2";
        String c = "ACC-C3";

        scheduleLeg(a, b, 4_200.00, "CIRCULAR_FLOW", 0);
        scheduleLeg(b, c, 4_050.00, "CIRCULAR_FLOW", 4);
        scheduleLeg(c, a, 3_900.00, "CIRCULAR_FLOW", 8);
    }

    /**
     * Publishes an eleven-leg fan-out / fan-in pattern.
     * ACC-O1 sprays to five mule accounts; each mule then forwards to ACC-D1.
     * The spray legs fire immediately, consolidation legs fire 6 seconds later.
     */
    public void injectFanOutFanIn() {
        log.info("[PATTERN] Injecting FAN_OUT_FAN_IN");

        String origin      = "ACC-O1";
        String destination = "ACC-D1";
        List<String> mules = List.of("ACC-M1", "ACC-M2", "ACC-M3", "ACC-M4", "ACC-M5");

        // Fan-out: origin → each mule
        double legAmount = 1_980.00;
        for (int i = 0; i < mules.size(); i++) {
            scheduleLeg(origin, mules.get(i), legAmount, "FAN_OUT_FAN_IN", i);
        }

        // Fan-in: each mule → destination, staggered after the fan-out
        for (int i = 0; i < mules.size(); i++) {
            scheduleLeg(mules.get(i), destination, legAmount - 30, "FAN_OUT_FAN_IN", 6 + i);
        }
    }

    /**
     * Publishes a six-hop rapid chain: ACC-R1 → ACC-R2 → … → ACC-R6.
     * All hops fire within a 20-second window to trigger the time-based detector.
     */
    public void injectRapidChain() {
        log.info("[PATTERN] Injecting RAPID_CHAIN");

        List<String> chain = List.of(
                "ACC-R1", "ACC-R2", "ACC-R3", "ACC-R4", "ACC-R5", "ACC-R6"
        );

        double amount = 7_500.00;
        for (int i = 0; i < chain.size() - 1; i++) {
            // Legs spaced 3 seconds apart — well within the 60s detection window
            scheduleLeg(chain.get(i), chain.get(i + 1), amount, "RAPID_CHAIN", i * 3L);
            amount -= 50; // slight decay to mimic fee deduction
        }
    }

    // ---------------------------------------------------------------
    // Internal helpers
    // ---------------------------------------------------------------

    private void scheduleLeg(String src,
                              String dst,
                              double amount,
                              String patternTag,
                              long delaySeconds) {
        scheduler.schedule(() -> {
            Transaction tx = Transaction.builder()
                    .transactionId(UUID.randomUUID().toString())
                    .sourceAccount(src)
                    .destinationAccount(dst)
                    .amount(amount)
                    .currency("GBP")
                    .timestampMs(System.currentTimeMillis())
                    .patternTag(patternTag)
                    .build();
            publisher.publish(tx);
        }, delaySeconds, TimeUnit.SECONDS);
    }
}
