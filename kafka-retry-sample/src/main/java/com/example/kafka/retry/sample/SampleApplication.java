package com.example.kafka.retry.sample;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Sample application demonstrating the Kafka Retry Framework.
 * <p>
 * This application sets up:
 * <ul>
 *     <li>A main topic consumer for order events</li>
 *     <li>4 retry tier consumers with increasing delays</li>
 *     <li>A Dead Letter Topic consumer</li>
 *     <li>REST API for DLT management</li>
 *     <li>Prometheus metrics endpoint</li>
 * </ul>
 */
@SpringBootApplication(scanBasePackages = {
        "com.example.kafka.retry.sample",
        "com.example.kafka.retry.autoconfigure",
        "com.example.kafka.retry.admin"
})
public class SampleApplication {

    public static void main(String[] args) {
        SpringApplication.run(SampleApplication.class, args);
    }
}
