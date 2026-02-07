package com.example.kafka.retry.sample.processor;

import com.example.kafka.retry.core.ErrorClassification;
import com.example.kafka.retry.core.ProcessingResult;
import com.example.kafka.retry.core.RetryMetadata;
import com.example.kafka.retry.processor.MessageProcessor;
import com.example.kafka.retry.sample.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Sample processor demonstrating retry behavior with simulated failures.
 */
@Component
public class OrderProcessor implements MessageProcessor<OrderEvent> {

    private static final Logger log = LoggerFactory.getLogger(OrderProcessor.class);

    // Simulated processed orders for idempotency checking
    private final Set<String> processedOrders = ConcurrentHashMap.newKeySet();
    
    // Random for simulating failures
    private final Random random = new Random();
    
    // Failure rate for simulation (0.0 to 1.0)
    private volatile double failureRate = 0.3;

    @Override
    public ProcessingResult process(OrderEvent order, RetryMetadata metadata) {
        long startTime = System.currentTimeMillis();

        log.info("Processing order: orderId={} customerId={} amount={} retryCount={}",
                order.orderId(), order.customerId(), order.amount(), metadata.getRetryCount());

        try {
            // Simulate validation
            validateOrder(order);

            // Simulate external service call (e.g., payment gateway)
            simulateExternalServiceCall(order, metadata);

            // Simulate database operation
            simulateDatabaseSave(order);

            // Mark as processed for idempotency
            processedOrders.add(order.orderId());

            long duration = System.currentTimeMillis() - startTime;
            log.info("Order processed successfully: orderId={} duration={}ms",
                    order.orderId(), duration);

            return ProcessingResult.success(duration);

        } catch (ValidationException e) {
            long duration = System.currentTimeMillis() - startTime;
            log.warn("Order validation failed: orderId={} error={}",
                    order.orderId(), e.getMessage());
            return ProcessingResult.failure(e, ErrorClassification.NON_RETRYABLE_VALIDATION, duration);

        } catch (PaymentGatewayException e) {
            long duration = System.currentTimeMillis() - startTime;
            log.warn("Payment gateway error: orderId={} error={}",
                    order.orderId(), e.getMessage());
            return ProcessingResult.failure(e, classifyError(e), duration);

        } catch (DatabaseException e) {
            long duration = System.currentTimeMillis() - startTime;
            log.warn("Database error: orderId={} error={}",
                    order.orderId(), e.getMessage());
            return ProcessingResult.failure(e, ErrorClassification.RETRYABLE_TEMPORARY_ERROR, duration);

        } catch (Exception e) {
            long duration = System.currentTimeMillis() - startTime;
            log.error("Unexpected error processing order: orderId={}",
                    order.orderId(), e);
            return ProcessingResult.failure(e, ErrorClassification.UNKNOWN, duration);
        }
    }

    @Override
    public boolean shouldProcess(OrderEvent order, RetryMetadata metadata) {
        // Idempotency check
        if (processedOrders.contains(order.orderId())) {
            log.info("Order already processed, skipping: orderId={}", order.orderId());
            return false;
        }
        return true;
    }

    @Override
    public String getSkipReason(OrderEvent order, RetryMetadata metadata) {
        if (processedOrders.contains(order.orderId())) {
            return "Duplicate order - already processed";
        }
        return "Unknown skip reason";
    }

    @Override
    public ErrorClassification classifyError(Throwable exception) {
        if (exception instanceof PaymentGatewayException pge) {
            return switch (pge.getErrorCode()) {
                case "TIMEOUT" -> ErrorClassification.RETRYABLE_TIMEOUT;
                case "UNAVAILABLE" -> ErrorClassification.RETRYABLE_SERVICE_UNAVAILABLE;
                case "RATE_LIMITED" -> ErrorClassification.RETRYABLE_RATE_LIMITED;
                case "DECLINED" -> ErrorClassification.NON_RETRYABLE_BUSINESS_RULE;
                case "INVALID_CARD" -> ErrorClassification.NON_RETRYABLE_VALIDATION;
                default -> ErrorClassification.RETRYABLE_TEMPORARY_ERROR;
            };
        }
        return null; // Let framework decide
    }

    private void validateOrder(OrderEvent order) {
        if (order.orderId() == null || order.orderId().isBlank()) {
            throw new ValidationException("Order ID is required");
        }
        if (order.amount() == null || order.amount().compareTo(BigDecimal.ZERO) <= 0) {
            throw new ValidationException("Order amount must be positive");
        }
        if (order.customerId() == null || order.customerId().isBlank()) {
            throw new ValidationException("Customer ID is required");
        }
    }

    private void simulateExternalServiceCall(OrderEvent order, RetryMetadata metadata) {
        // Simulate network latency
        try {
            Thread.sleep(50 + random.nextInt(100));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // Reduce failure rate on retries (simulating transient issues resolving)
        double adjustedFailureRate = failureRate / (1 + metadata.getRetryCount() * 0.5);

        if (random.nextDouble() < adjustedFailureRate) {
            String[] errorCodes = {"TIMEOUT", "UNAVAILABLE", "RATE_LIMITED"};
            String errorCode = errorCodes[random.nextInt(errorCodes.length)];
            throw new PaymentGatewayException(errorCode, "Simulated payment gateway failure");
        }
    }

    private void simulateDatabaseSave(OrderEvent order) {
        // Simulate database latency
        try {
            Thread.sleep(20 + random.nextInt(30));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // Occasional database errors
        if (random.nextDouble() < 0.05) {
            throw new DatabaseException("Simulated database connection error");
        }
    }

    /**
     * Sets the failure rate for testing.
     */
    public void setFailureRate(double rate) {
        this.failureRate = Math.max(0.0, Math.min(1.0, rate));
    }

    /**
     * Clears processed orders (for testing).
     */
    public void clearProcessedOrders() {
        processedOrders.clear();
    }

    // Custom exception classes

    public static class ValidationException extends RuntimeException {
        public ValidationException(String message) {
            super(message);
        }
    }

    public static class PaymentGatewayException extends RuntimeException {
        private final String errorCode;

        public PaymentGatewayException(String errorCode, String message) {
            super(message);
            this.errorCode = errorCode;
        }

        public String getErrorCode() {
            return errorCode;
        }
    }

    public static class DatabaseException extends RuntimeException {
        public DatabaseException(String message) {
            super(message);
        }
    }
}
