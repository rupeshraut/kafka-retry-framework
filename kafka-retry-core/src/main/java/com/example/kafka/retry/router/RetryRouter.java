package com.example.kafka.retry.router;

import com.example.kafka.retry.core.ProcessingResult;
import com.example.kafka.retry.core.RetryMetadata;
import com.example.kafka.retry.core.RoutingResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.concurrent.CompletableFuture;

/**
 * Routes failed messages to retry topics or DLT.
 */
public interface RetryRouter {

    /**
     * Routes a failed message to the appropriate retry topic or DLT.
     *
     * @param originalRecord the original consumer record
     * @param currentMetadata current retry metadata
     * @param failure the processing failure
     * @return future completing with the routing result
     */
    CompletableFuture<RoutingResult> route(
            ConsumerRecord<?, ?> originalRecord,
            RetryMetadata currentMetadata,
            ProcessingResult.Failure failure
    );

    /**
     * Gets the retry topic name for a tier.
     *
     * @param mainTopic the main topic name
     * @param tier the tier number
     * @return the retry topic name
     */
    String getRetryTopicName(String mainTopic, int tier);

    /**
     * Gets the DLT topic name.
     *
     * @param mainTopic the main topic name
     * @return the DLT topic name
     */
    String getDltTopicName(String mainTopic);

    /**
     * Checks if a topic is a retry topic.
     *
     * @param topic the topic name
     * @return true if this is a retry topic
     */
    boolean isRetryTopic(String topic);

    /**
     * Checks if a topic is a DLT.
     *
     * @param topic the topic name
     * @return true if this is a DLT
     */
    boolean isDltTopic(String topic);

    /**
     * Extracts the main topic name from a retry/DLT topic.
     *
     * @param topic the retry or DLT topic name
     * @return the main topic name
     */
    String extractMainTopic(String topic);
}
