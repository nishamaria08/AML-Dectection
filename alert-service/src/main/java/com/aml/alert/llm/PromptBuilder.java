package com.aml.alert.llm;

import com.aml.alert.model.Alert;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Constructs structured LLM prompts from {@link Alert} objects.
 *
 * <p>Each pattern type gets a bespoke prompt that explains the pattern's
 * significance to the model so it can produce an explanation targeted at
 * a compliance officer — not a data scientist. The prompt includes all
 * structured data from the alert (accounts, amounts, timing) so the LLM
 * does not need to speculate.
 *
 * <p>Prompts follow a consistent structure:
 * <ol>
 *   <li>Role assignment — establish the model as a compliance analyst.</li>
 *   <li>Pattern definition — explain what the pattern means in AML terms.</li>
 *   <li>Concrete evidence — the actual accounts, amounts, and timestamps.</li>
 *   <li>Output instruction — plain English, actionable, one paragraph.</li>
 * </ol>
 */
@Component
public class PromptBuilder {

    private static final DateTimeFormatter FORMATTER = DateTimeFormatter
            .ofPattern("HH:mm:ss")
            .withZone(ZoneId.of("UTC"));

    /**
     * Builds a prompt appropriate for the pattern type in the given alert.
     *
     * @param alert the detected AML alert; must not be {@code null}
     * @return a fully formed prompt string ready to send to the LLM
     */
    public String build(Alert alert) {
        return switch (alert.getPatternType()) {
            case "CIRCULAR_FLOW"  -> buildCircularFlowPrompt(alert);
            case "FAN_OUT_FAN_IN" -> buildFanOutFanInPrompt(alert);
            case "RAPID_CHAIN"    -> buildRapidChainPrompt(alert);
            default               -> buildGenericPrompt(alert);
        };
    }

    // ---------------------------------------------------------------
    // Pattern-specific prompt builders
    // ---------------------------------------------------------------

    private String buildCircularFlowPrompt(Alert alert) {
        String hopSummary = buildHopSummary(alert);
        long windowSecs   = alert.getWindowDurationMs() / 1000;

        return """
                You are a financial crime compliance analyst writing a case summary \
                for a senior investigator. Be factual, concise, and professional.

                PATTERN DETECTED: Circular Money Flow
                A circular flow occurs when funds are transferred through a chain of \
                accounts and ultimately return to the originating account. This creates \
                the appearance of legitimate economic activity while the money never \
                actually leaves the control of the original owner. It is a classic \
                layering technique in money laundering.

                EVIDENCE:
                %s
                Window: all transactions occurred within %d seconds of each other.
                Alert ID: %s
                Triggering transaction: %s

                Write a single paragraph explaining this alert to a compliance officer \
                who will decide whether to file a Suspicious Activity Report (SAR). \
                State clearly which accounts are involved, what the circular pattern \
                looks like, why it is suspicious, and what the officer should investigate \
                next. Do not use bullet points. Do not speculate beyond the evidence provided.
                """.formatted(hopSummary, windowSecs,
                alert.getAlertId(), alert.getTriggeringTransactionId());
    }

    private String buildFanOutFanInPrompt(Alert alert) {
        List<String> accounts = alert.getInvolvedAccounts();
        String origin         = accounts.isEmpty()  ? "unknown" : accounts.get(0);
        String destination    = accounts.isEmpty()  ? "unknown" : accounts.get(accounts.size() - 1);
        int    muleCount      = Math.max(0, accounts.size() - 2);
        String hopSummary     = buildHopSummary(alert);
        long   windowSecs     = alert.getWindowDurationMs() / 1000;

        return """
                You are a financial crime compliance analyst writing a case summary \
                for a senior investigator. Be factual, concise, and professional.

                PATTERN DETECTED: Fan-Out / Fan-In (Structuring / Smurfing)
                This pattern — also known as smurfing — involves a single origin account \
                distributing funds across multiple intermediary accounts, which then \
                consolidate the funds into a single destination. The intermediary layer \
                is used to fragment a large transaction into smaller amounts, each of \
                which individually falls below automated detection thresholds. The funds \
                are then reunited at the destination.

                EVIDENCE:
                Origin account: %s
                Destination account: %s
                Number of intermediary (mule) accounts: %d
                %s
                Window: all transactions occurred within %d seconds of each other.
                Alert ID: %s

                Write a single paragraph explaining this alert to a compliance officer \
                who will decide whether to file a Suspicious Activity Report (SAR). \
                Describe the origin, the fan-out to intermediaries, and the convergence \
                at the destination. Explain why this structure is a known money laundering \
                technique and what the officer should look at next. Do not use bullet points.
                """.formatted(origin, destination, muleCount, hopSummary, windowSecs,
                alert.getAlertId());
    }

    private String buildRapidChainPrompt(Alert alert) {
        String hopSummary = buildHopSummary(alert);
        int    hopCount   = alert.getInvolvedAccounts().size();
        long   windowSecs = alert.getWindowDurationMs() / 1000;

        return """
                You are a financial crime compliance analyst writing a case summary \
                for a senior investigator. Be factual, concise, and professional.

                PATTERN DETECTED: Rapid Chaining (Layering)
                Rapid chaining occurs when funds move through a sequence of accounts \
                in quick succession within a short time window. Each individual transfer \
                appears normal in isolation, but the speed and sequential nature of the \
                hops indicates coordinated behaviour designed to obscure the original \
                source of the funds. This is a textbook layering technique.

                EVIDENCE:
                Number of accounts in chain: %d
                %s
                Window: all hops occurred within %d seconds.
                Alert ID: %s
                Triggering transaction: %s

                Write a single paragraph explaining this alert to a compliance officer \
                who will decide whether to file a Suspicious Activity Report (SAR). \
                Describe the chain of accounts, the speed at which funds moved, why \
                this behaviour is suspicious, and what the officer should prioritise \
                investigating. Do not use bullet points. Do not speculate beyond the \
                evidence provided.
                """.formatted(hopCount, hopSummary, windowSecs,
                alert.getAlertId(), alert.getTriggeringTransactionId());
    }

    private String buildGenericPrompt(Alert alert) {
        return """
                You are a financial crime compliance analyst. An automated AML system \
                has flagged the following alert. Write a one-paragraph plain-English \
                explanation for a compliance officer.

                Pattern type: %s
                Involved accounts: %s
                Amounts (%s): %s
                Detected at: %s
                Alert ID: %s
                """.formatted(
                alert.getPatternType(),
                alert.getInvolvedAccounts(),
                alert.getCurrency(),
                alert.getAmounts(),
                FORMATTER.format(Instant.ofEpochMilli(alert.getDetectedAtMs())),
                alert.getAlertId());
    }

    // ---------------------------------------------------------------
    // Shared helpers
    // ---------------------------------------------------------------

    /**
     * Builds a human-readable hop-by-hop summary of the transaction chain,
     * e.g. "ACC-C1 → ACC-C2: £4,200.00 at 14:03:22".
     */
    private String buildHopSummary(Alert alert) {
        List<String> accounts = alert.getInvolvedAccounts();
        List<Double> amounts  = alert.getAmounts();

        if (accounts == null || accounts.size() < 2) {
            return "  (insufficient account data)";
        }

        int hopCount = Math.min(accounts.size() - 1,
                amounts != null ? amounts.size() : accounts.size() - 1);

        return IntStream.range(0, hopCount)
                .mapToObj(i -> {
                    double amount = (amounts != null && i < amounts.size())
                            ? amounts.get(i) : 0.0;
                    return "  %s → %s: %s %.2f".formatted(
                            accounts.get(i),
                            accounts.get(i + 1),
                            alert.getCurrency() != null ? alert.getCurrency() : "GBP",
                            amount);
                })
                .collect(Collectors.joining("\n"));
    }
}
