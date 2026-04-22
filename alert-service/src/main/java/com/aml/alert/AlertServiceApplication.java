package com.aml.alert;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

/**
 * Entry point for the AML alert service.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Consumes confirmed AML pattern alerts from the Kafka
 *       {@code aml-alerts} topic.</li>
 *   <li>Builds a structured prompt from the alert's evidence.</li>
 *   <li>Calls the LLM API to generate a plain-English case summary.</li>
 *   <li>Logs the summary for the compliance officer.</li>
 * </ul>
 */
@SpringBootApplication
public class AlertServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(AlertServiceApplication.class, args);
    }

    /**
     * Shared {@link ObjectMapper} bean used by both the Kafka consumer
     * (for deserialising alert JSON) and the LLM client (for building
     * the request body).
     */
    @Bean
    public ObjectMapper objectMapper() {
        return new ObjectMapper();
    }
}
