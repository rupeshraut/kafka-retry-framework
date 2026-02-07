package com.example.kafka.retry.core;

/**
 * Classification of errors for retry decision making.
 * <p>
 * Errors are categorized into three main groups:
 * <ul>
 *     <li>RETRYABLE - Transient failures that may succeed on retry</li>
 *     <li>NON_RETRYABLE - Permanent failures that will never succeed</li>
 *     <li>UNKNOWN - Unclassified errors requiring investigation</li>
 * </ul>
 */
public enum ErrorClassification {

    // ========== Retryable - Transient Failures ==========
    
    /**
     * Network timeout - downstream service took too long to respond.
     */
    RETRYABLE_TIMEOUT(true, false),
    
    /**
     * Connection failure - unable to establish connection to downstream service.
     */
    RETRYABLE_CONNECTION(true, false),
    
    /**
     * Circuit breaker is open - protecting downstream service.
     */
    RETRYABLE_CIRCUIT_OPEN(true, false),
    
    /**
     * Rate limited by downstream service (HTTP 429).
     */
    RETRYABLE_RATE_LIMITED(true, false),
    
    /**
     * Service unavailable (HTTP 503) - temporary outage.
     */
    RETRYABLE_SERVICE_UNAVAILABLE(true, false),
    
    /**
     * Database deadlock or lock timeout.
     */
    RETRYABLE_LOCK_CONFLICT(true, false),
    
    /**
     * Generic temporary/transient error.
     */
    RETRYABLE_TEMPORARY_ERROR(true, false),
    
    /**
     * Optimistic locking failure - concurrent modification detected.
     */
    RETRYABLE_OPTIMISTIC_LOCK(true, false),
    
    /**
     * Resource temporarily exhausted (thread pool, connection pool).
     */
    RETRYABLE_RESOURCE_EXHAUSTED(true, false),

    // ========== Non-Retryable - Permanent Failures ==========
    
    /**
     * Validation failure - message payload is invalid.
     */
    NON_RETRYABLE_VALIDATION(false, true),
    
    /**
     * Authentication failure - invalid credentials.
     */
    NON_RETRYABLE_AUTHENTICATION(false, true),
    
    /**
     * Authorization failure - insufficient permissions.
     */
    NON_RETRYABLE_AUTHORIZATION(false, true),
    
    /**
     * Resource not found (HTTP 404) - referenced entity doesn't exist.
     */
    NON_RETRYABLE_NOT_FOUND(false, false),
    
    /**
     * Business rule violation - processing violates domain rules.
     */
    NON_RETRYABLE_BUSINESS_RULE(false, false),
    
    /**
     * Deserialization failure - message cannot be parsed.
     */
    NON_RETRYABLE_DESERIALIZATION(false, true),
    
    /**
     * Duplicate message - already processed (idempotency check).
     */
    NON_RETRYABLE_DUPLICATE(false, false),
    
    /**
     * Message is a poison pill - causes processor to fail consistently.
     */
    NON_RETRYABLE_POISON_PILL(false, true),
    
    /**
     * Schema mismatch - message doesn't match expected schema.
     */
    NON_RETRYABLE_SCHEMA_MISMATCH(false, true),
    
    /**
     * Conflict that cannot be resolved (HTTP 409 with no resolution path).
     */
    NON_RETRYABLE_CONFLICT(false, false),

    // ========== Unknown - Needs Investigation ==========
    
    /**
     * Unclassified error - requires manual investigation.
     */
    UNKNOWN(false, true);

    private final boolean retryable;
    private final boolean alertImmediately;

    ErrorClassification(boolean retryable, boolean alertImmediately) {
        this.retryable = retryable;
        this.alertImmediately = alertImmediately;
    }

    /**
     * @return true if this error type should be retried
     */
    public boolean isRetryable() {
        return retryable;
    }

    /**
     * @return true if this error should trigger an immediate alert
     */
    public boolean shouldAlertImmediately() {
        return alertImmediately;
    }

    /**
     * @return true if this is a permanent failure
     */
    public boolean isPermanent() {
        return !retryable && this != UNKNOWN;
    }

    /**
     * @return true if this error indicates a potential poison pill
     */
    public boolean isPoisonPill() {
        return this == NON_RETRYABLE_DESERIALIZATION 
            || this == NON_RETRYABLE_POISON_PILL
            || this == NON_RETRYABLE_SCHEMA_MISMATCH;
    }
}
