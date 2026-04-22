package com.aml.alert.llm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Sends prompts to the Anthropic Claude API and returns the plain-text
 * response.
 *
 * <p>Uses Java 11+ {@link HttpClient} directly — no third-party HTTP
 * library required. The client is a singleton; {@link HttpClient} is
 * thread-safe and designed for reuse across requests.
 *
 * <h3>API contract</h3>
 * POST {@code https://api.anthropic.com/v1/messages}
 * <pre>
 * Headers:
 *   Content-Type: application/json
 *   x-api-key: &lt;ANTHROPIC_API_KEY&gt;
 *   anthropic-version: 2023-06-01
 *
 * Body:
 * {
 *   "model": "claude-haiku-4-5-20251001",
 *   "max_tokens": 1024,
 *   "messages": [{ "role": "user", "content": "&lt;prompt&gt;" }]
 * }
 *
 * Response (relevant fields):
 * {
 *   "content": [{ "type": "text", "text": "&lt;explanation&gt;" }]
 * }
 * </pre>
 */
@Slf4j
@Service
public class LlmClient {

    private static final String ANTHROPIC_VERSION = "2023-06-01";
    private static final int    MAX_TOKENS        = 1024;

    @Value("${aml.llm.api-key}")
    private String apiKey;

    @Value("${aml.llm.model}")
    private String model;

    @Value("${aml.llm.api-url}")
    private String apiUrl;

    private final HttpClient   httpClient   = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();

    private final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * Sends the given prompt to the LLM and returns the generated explanation.
     *
     * @param prompt the fully formed prompt string
     * @return the model's plain-text response
     * @throws LlmException if the API call fails or returns a non-200 status
     */
    public String explain(String prompt) {
        if (apiKey == null || apiKey.isBlank()) {
            log.warn("ANTHROPIC_API_KEY is not set — returning placeholder explanation.");
            return "[LLM explanation unavailable: API key not configured]";
        }

        try {
            String requestBody = buildRequestBody(prompt);

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(apiUrl))
                    .timeout(Duration.ofSeconds(30))
                    .header("Content-Type",      "application/json")
                    .header("x-api-key",          apiKey)
                    .header("anthropic-version",  ANTHROPIC_VERSION)
                    .POST(HttpRequest.BodyPublishers.ofString(requestBody))
                    .build();

            HttpResponse<String> response =
                    httpClient.send(request, HttpResponse.BodyHandlers.ofString());

            if (response.statusCode() != 200) {
                log.error("LLM API returned status {}: {}", response.statusCode(), response.body());
                throw new LlmException("API returned HTTP " + response.statusCode());
            }

            return parseExplanation(response.body());

        } catch (LlmException e) {
            throw e;
        } catch (Exception e) {
            throw new LlmException("LLM API call failed: " + e.getMessage(), e);
        }
    }

    // ---------------------------------------------------------------
    // Private helpers
    // ---------------------------------------------------------------

    private String buildRequestBody(String prompt) throws Exception {
        Map<String, Object> body = Map.of(
                "model",      model,
                "max_tokens", MAX_TOKENS,
                "messages",   List.of(
                        Map.of("role", "user", "content", prompt)
                )
        );
        return objectMapper.writeValueAsString(body);
    }

    private String parseExplanation(String responseBody) throws Exception {
        JsonNode root    = objectMapper.readTree(responseBody);
        JsonNode content = root.path("content");

        if (content.isArray() && !content.isEmpty()) {
            return content.get(0).path("text").asText();
        }

        log.error("Unexpected LLM response structure: {}", responseBody);
        throw new LlmException("Could not extract text from LLM response");
    }

    // ---------------------------------------------------------------
    // Checked exception wrapper
    // ---------------------------------------------------------------

    public static class LlmException extends RuntimeException {
        public LlmException(String message)                  { super(message); }
        public LlmException(String message, Throwable cause) { super(message, cause); }
    }
}
