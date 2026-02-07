# Kafka Retry Framework

A production-grade, tiered retry implementation for Apache Kafka with Spring Boot integration.

## Features

- **Tiered Retry Topics** - Non-blocking retries with configurable delays per tier
- **Partition Pause/Resume** - Honors delays without blocking other partitions
- **Error Classification** - Automatic classification of retryable vs non-retryable errors
- **Dead Letter Topic (DLT)** - Captures messages that exhaust all retries
- **DLT Admin API** - REST endpoints for viewing, replaying, and managing failed messages
- **Observability** - Comprehensive metrics via Micrometer
- **Distributed Tracing** - Correlation ID propagation through all retry attempts
- **Spring Boot Auto-Configuration** - Easy setup with YAML configuration

## Architecture

```
┌─────────────┐     ┌─────────────────┐     ┌─────────────────────┐
│  Producer   │────▶│   Main Topic    │────▶│   Main Consumer     │
└─────────────┘     └─────────────────┘     └──────────┬──────────┘
                                                       │
                                            On Failure │
                                                       ▼
                    ┌─────────────────┐     ┌─────────────────────┐
                    │  Retry Topic 1  │◀────│   Retry Router      │
                    │    (30 sec)     │     └─────────────────────┘
                    └────────┬────────┘
                             │
                             ▼
                    ┌─────────────────┐
                    │  Retry Topic 2  │
                    │    (5 min)      │
                    └────────┬────────┘
                             │
                             ▼
                    ┌─────────────────┐
                    │  Retry Topic 3  │
                    │    (30 min)     │
                    └────────┬────────┘
                             │
                             ▼
                    ┌─────────────────┐
                    │  Retry Topic 4  │
                    │    (2 hours)    │
                    └────────┬────────┘
                             │
                    Max Retries Exhausted
                             │
                             ▼
                    ┌─────────────────┐
                    │      DLT        │
                    │ (Dead Letter)   │
                    └─────────────────┘
```

## Quick Start

### 1. Add Dependencies

```gradle
dependencies {
    implementation 'com.example:kafka-retry-spring-boot-starter:1.0.0-SNAPSHOT'
    implementation 'com.example:kafka-retry-admin:1.0.0-SNAPSHOT'  // Optional: DLT Admin API
}
```

### 2. Implement MessageProcessor

```java
@Component
public class OrderProcessor implements MessageProcessor<OrderEvent> {

    @Override
    public ProcessingResult process(OrderEvent order, RetryMetadata metadata) {
        long startTime = System.currentTimeMillis();
        try {
            // Your business logic here
            orderService.processOrder(order);
            return ProcessingResult.success(System.currentTimeMillis() - startTime);
        } catch (Exception e) {
            return ProcessingResult.failure(e, 
                    classifyError(e), 
                    System.currentTimeMillis() - startTime);
        }
    }

    @Override
    public ErrorClassification classifyError(Throwable exception) {
        if (exception instanceof PaymentDeclinedException) {
            return ErrorClassification.NON_RETRYABLE_BUSINESS_RULE;
        }
        if (exception instanceof ServiceUnavailableException) {
            return ErrorClassification.RETRYABLE_SERVICE_UNAVAILABLE;
        }
        return null; // Let framework decide
    }
}
```

### 3. Configure in application.yml

```yaml
kafka:
  retry:
    enabled: true
    topics:
      orders.events:
        max-total-retry-duration: PT24H
        tiers:
          - tier: 1
            delay: PT30S
            partitions: 6
          - tier: 2
            delay: PT5M
            partitions: 4
          - tier: 3
            delay: PT30M
            partitions: 2
          - tier: 4
            delay: PT2H
            partitions: 2
        dlt:
          partitions: 2
          retention: P30D
          alert-on-arrival: true
```

### 4. Set Up Consumer Containers

```java
@Configuration
public class KafkaConfig {

    @Bean
    public List<ConcurrentMessageListenerContainer<String, OrderEvent>> orderConsumers(
            ConsumerFactory<String, OrderEvent> consumerFactory,
            OrderProcessor processor,
            ErrorClassifier errorClassifier,
            RetryRouter retryRouter,
            HeaderCodec headerCodec,
            RetryMetricsRecorder metricsRecorder,
            ApplicationEventPublisher eventPublisher) {

        RetryTopicConfiguration config = RetryTopicConfiguration.withDefaults("orders.events");

        return RetryConsumerContainerFactory.<String, OrderEvent>builder()
                .consumerFactory(consumerFactory)
                .configuration(config)
                .processor(processor)
                .errorClassifier(errorClassifier)
                .retryRouter(retryRouter)
                .headerCodec(headerCodec)
                .metricsRecorder(metricsRecorder)
                .eventPublisher(eventPublisher)
                .build()
                .createAllContainers();
    }
}
```

## DLT Admin API

The admin module provides REST endpoints for managing DLT messages:

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/v1/dlt/messages` | GET | List DLT messages |
| `/api/v1/dlt/messages/{id}` | GET | Get message details |
| `/api/v1/dlt/messages/{id}/replay` | POST | Replay message |
| `/api/v1/dlt/messages/replay-batch` | POST | Replay multiple messages |
| `/api/v1/dlt/messages/{id}/discard` | POST | Discard message |
| `/api/v1/dlt/stats/{topic}` | GET | Get DLT statistics |

## Metrics

The framework exposes the following Micrometer metrics:

| Metric | Type | Description |
|--------|------|-------------|
| `kafka.retry.messages.received` | Counter | Messages received per tier |
| `kafka.retry.messages.processed` | Counter | Messages processed by outcome |
| `kafka.retry.messages.routed` | Counter | Messages routed to retry/DLT |
| `kafka.retry.processing.duration` | Timer | Processing duration |
| `kafka.retry.dlt.received` | Counter | Messages landing in DLT |
| `kafka.retry.tier.depth` | Gauge | Current queue depth per tier |

## Header Format

All retry metadata is stored in Kafka headers with the `x-retry-` prefix:

| Header | Description |
|--------|-------------|
| `x-retry-correlation-id` | Unique message correlation ID |
| `x-retry-original-topic` | Original topic name |
| `x-retry-retry-count` | Current retry count |
| `x-retry-current-tier` | Current retry tier |
| `x-retry-next-retry-time` | Scheduled retry time (ISO-8601) |
| `x-retry-last-error-type` | Error classification |
| `x-retry-last-error-message` | Error message |

## Building

```bash
./gradlew build
```

## Running the Sample

```bash
# Start Kafka (using Docker)
docker-compose up -d

# Run the sample application
./gradlew :kafka-retry-sample:bootRun
```

## License

Apache License 2.0
