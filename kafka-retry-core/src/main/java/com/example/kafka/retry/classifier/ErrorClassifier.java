package com.example.kafka.retry.classifier;

import com.example.kafka.retry.core.ErrorClassification;

/**
 * Interface for classifying exceptions into retry categories.
 * <p>
 * Implementations map exceptions to {@link ErrorClassification} values
 * which determine retry behavior.
 */
public interface ErrorClassifier {

    /**
     * Classifies an exception.
     *
     * @param exception the exception to classify
     * @return the classification
     */
    ErrorClassification classify(Throwable exception);

    /**
     * Registers a custom classifier for a specific exception type.
     *
     * @param exceptionType the exception class to match
     * @param classification the classification to return
     */
    void register(Class<? extends Throwable> exceptionType, ErrorClassification classification);

    /**
     * Registers a custom classifier with custom logic.
     *
     * @param exceptionType the exception class to match
     * @param classifier function to classify the exception
     */
    void register(Class<? extends Throwable> exceptionType, 
                  java.util.function.Function<Throwable, ErrorClassification> classifier);

    /**
     * Clears all custom registrations.
     */
    void clearRegistrations();
}
