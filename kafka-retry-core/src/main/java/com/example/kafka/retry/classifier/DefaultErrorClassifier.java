package com.example.kafka.retry.classifier;

import com.example.kafka.retry.core.ErrorClassification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/**
 * Default implementation of {@link ErrorClassifier} with mappings for
 * common exception types.
 * <p>
 * Classification priority:
 * <ol>
 *     <li>Custom registered classifiers (checked first)</li>
 *     <li>Built-in exception mappings</li>
 *     <li>Exception class name pattern matching</li>
 *     <li>Default to UNKNOWN</li>
 * </ol>
 * <p>
 * Thread-safe - can be used as a singleton.
 */
public class DefaultErrorClassifier implements ErrorClassifier {

    private static final Logger log = LoggerFactory.getLogger(DefaultErrorClassifier.class);

    private final Map<Class<? extends Throwable>, Function<Throwable, ErrorClassification>> customClassifiers;

    public DefaultErrorClassifier() {
        this.customClassifiers = new ConcurrentHashMap<>();
    }

    @Override
    public ErrorClassification classify(Throwable exception) {
        if (exception == null) {
            return ErrorClassification.UNKNOWN;
        }

        // Unwrap common wrapper exceptions
        Throwable cause = unwrap(exception);

        // Check custom classifiers first
        ErrorClassification custom = checkCustomClassifiers(cause);
        if (custom != null) {
            return custom;
        }

        // Check built-in mappings
        ErrorClassification builtIn = classifyBuiltIn(cause);
        if (builtIn != null) {
            return builtIn;
        }

        // Check exception class name patterns
        ErrorClassification byName = classifyByClassName(cause);
        if (byName != null) {
            return byName;
        }

        log.debug("Unclassified exception: {}", cause.getClass().getName());
        return ErrorClassification.UNKNOWN;
    }

    @Override
    public void register(Class<? extends Throwable> exceptionType, ErrorClassification classification) {
        customClassifiers.put(exceptionType, e -> classification);
    }

    @Override
    public void register(Class<? extends Throwable> exceptionType,
                        Function<Throwable, ErrorClassification> classifier) {
        customClassifiers.put(exceptionType, classifier);
    }

    @Override
    public void clearRegistrations() {
        customClassifiers.clear();
    }

    /**
     * Unwraps common wrapper exceptions to get the root cause.
     */
    private Throwable unwrap(Throwable exception) {
        Throwable current = exception;
        
        // Unwrap common wrappers
        while (current != null) {
            String className = current.getClass().getName();
            
            // Check if this is a wrapper that should be unwrapped
            if (isWrapper(className) && current.getCause() != null) {
                current = current.getCause();
            } else {
                break;
            }
        }
        
        return current != null ? current : exception;
    }

    private boolean isWrapper(String className) {
        return className.contains("CompletionException") ||
               className.contains("ExecutionException") ||
               className.contains("UndeclaredThrowableException") ||
               className.contains("InvocationTargetException");
    }

    /**
     * Checks custom registered classifiers.
     */
    private ErrorClassification checkCustomClassifiers(Throwable exception) {
        // Check exact class match
        Function<Throwable, ErrorClassification> classifier = 
                customClassifiers.get(exception.getClass());
        if (classifier != null) {
            return classifier.apply(exception);
        }

        // Check superclasses and interfaces
        for (Map.Entry<Class<? extends Throwable>, Function<Throwable, ErrorClassification>> entry 
                : customClassifiers.entrySet()) {
            if (entry.getKey().isInstance(exception)) {
                return entry.getValue().apply(exception);
            }
        }

        return null;
    }

    /**
     * Classifies common built-in exception types.
     */
    private ErrorClassification classifyBuiltIn(Throwable exception) {
        // ========== Network/Connection Errors (Retryable) ==========
        if (exception instanceof ConnectException) {
            return ErrorClassification.RETRYABLE_CONNECTION;
        }
        if (exception instanceof SocketTimeoutException) {
            return ErrorClassification.RETRYABLE_TIMEOUT;
        }
        if (exception instanceof SocketException) {
            return ErrorClassification.RETRYABLE_CONNECTION;
        }
        if (exception instanceof UnknownHostException) {
            return ErrorClassification.RETRYABLE_CONNECTION;
        }
        if (exception instanceof TimeoutException) {
            return ErrorClassification.RETRYABLE_TIMEOUT;
        }
        
        // ========== I/O Errors ==========
        if (exception instanceof IOException) {
            // Generic I/O errors are often retryable
            return ErrorClassification.RETRYABLE_TEMPORARY_ERROR;
        }

        // ========== Thread Pool Exhaustion (Retryable) ==========
        if (exception instanceof RejectedExecutionException) {
            return ErrorClassification.RETRYABLE_RESOURCE_EXHAUSTED;
        }

        // ========== SQL Errors ==========
        if (exception instanceof SQLTransientException) {
            return ErrorClassification.RETRYABLE_TEMPORARY_ERROR;
        }
        if (exception instanceof SQLException) {
            SQLException sqlEx = (SQLException) exception;
            // Deadlock or lock timeout
            if (sqlEx.getSQLState() != null && sqlEx.getSQLState().startsWith("40")) {
                return ErrorClassification.RETRYABLE_LOCK_CONFLICT;
            }
            // Connection errors
            if (sqlEx.getSQLState() != null && sqlEx.getSQLState().startsWith("08")) {
                return ErrorClassification.RETRYABLE_CONNECTION;
            }
        }

        // ========== Validation Errors (Non-Retryable) ==========
        if (exception instanceof IllegalArgumentException) {
            return ErrorClassification.NON_RETRYABLE_VALIDATION;
        }
        if (exception instanceof NullPointerException) {
            return ErrorClassification.NON_RETRYABLE_VALIDATION;
        }

        // ========== Security Errors (Non-Retryable) ==========
        if (exception instanceof SecurityException) {
            return ErrorClassification.NON_RETRYABLE_AUTHORIZATION;
        }

        return null;
    }

    /**
     * Classifies based on exception class name patterns.
     * Useful for third-party exceptions without direct dependencies.
     */
    private ErrorClassification classifyByClassName(Throwable exception) {
        String className = exception.getClass().getName().toLowerCase();
        String message = exception.getMessage() != null ? 
                exception.getMessage().toLowerCase() : "";

        // ========== Spring Exceptions ==========
        if (className.contains("resourceaccessexception")) {
            return ErrorClassification.RETRYABLE_CONNECTION;
        }
        if (className.contains("httpclientexception")) {
            return ErrorClassification.RETRYABLE_TEMPORARY_ERROR;
        }
        if (className.contains("httpserverexception")) {
            // Check for specific status codes in message
            if (message.contains("503") || message.contains("502") || message.contains("504")) {
                return ErrorClassification.RETRYABLE_SERVICE_UNAVAILABLE;
            }
            if (message.contains("429")) {
                return ErrorClassification.RETRYABLE_RATE_LIMITED;
            }
            if (message.contains("401")) {
                return ErrorClassification.NON_RETRYABLE_AUTHENTICATION;
            }
            if (message.contains("403")) {
                return ErrorClassification.NON_RETRYABLE_AUTHORIZATION;
            }
            if (message.contains("404")) {
                return ErrorClassification.NON_RETRYABLE_NOT_FOUND;
            }
            if (message.contains("400") || message.contains("422")) {
                return ErrorClassification.NON_RETRYABLE_VALIDATION;
            }
        }

        // ========== Resilience4j ==========
        if (className.contains("circuitbreaker") && 
            className.contains("callnotpermitted")) {
            return ErrorClassification.RETRYABLE_CIRCUIT_OPEN;
        }
        if (className.contains("bulkhead") && 
            className.contains("fullexception")) {
            return ErrorClassification.RETRYABLE_RESOURCE_EXHAUSTED;
        }
        if (className.contains("ratelimiter")) {
            return ErrorClassification.RETRYABLE_RATE_LIMITED;
        }

        // ========== Hibernate/JPA ==========
        if (className.contains("optimisticlockexception") ||
            className.contains("optimisticlockingfailure") ||
            className.contains("staleobjectstateexception")) {
            return ErrorClassification.RETRYABLE_OPTIMISTIC_LOCK;
        }
        if (className.contains("pessimisticlockexception") ||
            className.contains("lockacquisitionexception")) {
            return ErrorClassification.RETRYABLE_LOCK_CONFLICT;
        }
        if (className.contains("constraintviolation")) {
            return ErrorClassification.NON_RETRYABLE_VALIDATION;
        }

        // ========== MongoDB ==========
        if (className.contains("mongotimeoutexception")) {
            return ErrorClassification.RETRYABLE_TIMEOUT;
        }
        if (className.contains("mongosocketexception")) {
            return ErrorClassification.RETRYABLE_CONNECTION;
        }
        if (className.contains("duplicatekeyexception")) {
            return ErrorClassification.NON_RETRYABLE_DUPLICATE;
        }
        if (className.contains("writeconcernexception")) {
            return ErrorClassification.RETRYABLE_TEMPORARY_ERROR;
        }

        // ========== Kafka ==========
        if (className.contains("retriableexception")) {
            return ErrorClassification.RETRYABLE_TEMPORARY_ERROR;
        }
        if (className.contains("recordtoolarge")) {
            return ErrorClassification.NON_RETRYABLE_POISON_PILL;
        }

        // ========== Serialization ==========
        if (className.contains("serializationexception") ||
            className.contains("deserializationexception") ||
            className.contains("jsonparse") ||
            className.contains("jacksonexception")) {
            return ErrorClassification.NON_RETRYABLE_DESERIALIZATION;
        }

        // ========== Validation ==========
        if (className.contains("validation") || 
            className.contains("methodargumentnotvalid") ||
            className.contains("bindexception")) {
            return ErrorClassification.NON_RETRYABLE_VALIDATION;
        }

        // ========== Authentication/Authorization ==========
        if (className.contains("authentication") || 
            className.contains("badcredentials")) {
            return ErrorClassification.NON_RETRYABLE_AUTHENTICATION;
        }
        if (className.contains("accessdenied") || 
            className.contains("authorization") ||
            className.contains("forbidden")) {
            return ErrorClassification.NON_RETRYABLE_AUTHORIZATION;
        }

        return null;
    }

    /**
     * Creates a builder for fluent configuration.
     */
    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private final DefaultErrorClassifier classifier = new DefaultErrorClassifier();

        public Builder register(Class<? extends Throwable> type, ErrorClassification classification) {
            classifier.register(type, classification);
            return this;
        }

        public Builder register(Class<? extends Throwable> type,
                               Function<Throwable, ErrorClassification> fn) {
            classifier.register(type, fn);
            return this;
        }

        public DefaultErrorClassifier build() {
            return classifier;
        }
    }
}
