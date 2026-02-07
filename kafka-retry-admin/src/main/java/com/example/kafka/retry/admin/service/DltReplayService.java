package com.example.kafka.retry.admin.service;

import com.example.kafka.retry.admin.model.DltMessage;
import com.example.kafka.retry.admin.repository.DltMessageRepository;
import com.example.kafka.retry.core.RetryMetadata;
import com.example.kafka.retry.header.HeaderCodec;
import com.example.kafka.retry.header.RetryHeaders;
import com.example.kafka.retry.metrics.RetryMetricsRecorder;
import com.example.kafka.retry.router.RetryRouter;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Service for replaying messages from the Dead Letter Topic.
 */
public class DltReplayService {

    private static final Logger log = LoggerFactory.getLogger(DltReplayService.class);

    private final DltMessageRepository repository;
    private final KafkaTemplate<Object, Object> kafkaTemplate;
    private final HeaderCodec headerCodec;
    private final RetryMetricsRecorder metricsRecorder;
    private final RetryRouter retryRouter;

    public DltReplayService(
            DltMessageRepository repository,
            KafkaTemplate<Object, Object> kafkaTemplate,
            HeaderCodec headerCodec,
            RetryMetricsRecorder metricsRecorder,
            RetryRouter retryRouter) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
        this.headerCodec = headerCodec;
        this.metricsRecorder = metricsRecorder;
        this.retryRouter = retryRouter;
    }

    /**
     * Replays a single message from DLT.
     *
     * @param messageId the DLT message ID
     * @param options replay options
     * @return the replay result
     */
    public CompletableFuture<ReplayResult> replay(String messageId, ReplayOptions options) {
        DltMessage message = repository.findById(messageId)
                .orElseThrow(() -> new IllegalArgumentException("Message not found: " + messageId));

        if (message.getStatus() != DltMessage.DltMessageStatus.PENDING &&
            message.getStatus() != DltMessage.DltMessageStatus.INVESTIGATING) {
            throw new IllegalStateException("Message cannot be replayed in status: " + message.getStatus());
        }

        String replayId = UUID.randomUUID().toString();
        String targetTopic = determineTargetTopic(message, options);

        log.info("Replaying message: id={} correlationId={} targetTopic={} replayId={}",
                messageId, message.getCorrelationId(), targetTopic, replayId);

        // Build replay headers
        RecordHeaders headers = buildReplayHeaders(message, replayId, options);

        // Create producer record
        ProducerRecord<Object, Object> record = new ProducerRecord<>(
                targetTopic,
                null, // Let Kafka assign partition based on key
                message.getKey(),
                message.getPayload(),
                headers
        );

        return kafkaTemplate.send(record)
                .thenApply(sendResult -> {
                    // Update message status
                    message.setStatus(DltMessage.DltMessageStatus.REPLAYED);
                    message.setReplayedAt(Instant.now());
                    message.setReplayedBy(options.replayedBy());
                    message.setReplayTargetTopic(targetTopic);
                    repository.save(message);

                    metricsRecorder.recordDltReplay(message.getTopic(), options.reason());

                    log.info("Message replayed successfully: id={} correlationId={} " +
                             "targetTopic={} partition={} offset={}",
                            messageId, message.getCorrelationId(), targetTopic,
                            sendResult.getRecordMetadata().partition(),
                            sendResult.getRecordMetadata().offset());

                    return new ReplayResult(
                            messageId,
                            replayId,
                            targetTopic,
                            sendResult.getRecordMetadata().partition(),
                            sendResult.getRecordMetadata().offset(),
                            true,
                            null
                    );
                })
                .exceptionally(ex -> {
                    log.error("Failed to replay message: id={} correlationId={}",
                            messageId, message.getCorrelationId(), ex);
                    return new ReplayResult(
                            messageId,
                            replayId,
                            targetTopic,
                            -1,
                            -1,
                            false,
                            ex.getMessage()
                    );
                })
                .toCompletableFuture();
    }

    /**
     * Replays multiple messages in batch.
     *
     * @param messageIds list of message IDs to replay
     * @param options replay options
     * @return list of replay results
     */
    public List<ReplayResult> replayBatch(List<String> messageIds, ReplayOptions options) {
        List<ReplayResult> results = new ArrayList<>();
        
        for (String messageId : messageIds) {
            try {
                ReplayResult result = replay(messageId, options).join();
                results.add(result);
            } catch (Exception e) {
                log.error("Failed to replay message in batch: id={}", messageId, e);
                results.add(new ReplayResult(
                        messageId,
                        null,
                        null,
                        -1,
                        -1,
                        false,
                        e.getMessage()
                ));
            }
        }
        
        return results;
    }

    /**
     * Discards a message (marks it as not to be retried).
     *
     * @param messageId the message ID
     * @param reason the reason for discarding
     * @param discardedBy who discarded it
     * @return the updated message
     */
    public DltMessage discard(String messageId, String reason, String discardedBy) {
        DltMessage message = repository.findById(messageId)
                .orElseThrow(() -> new IllegalArgumentException("Message not found: " + messageId));

        message.setStatus(DltMessage.DltMessageStatus.DISCARDED);
        message.setDiscardReason(reason);
        message.setNotes("Discarded by " + discardedBy + " at " + Instant.now());
        
        repository.save(message);
        
        log.info("Message discarded: id={} correlationId={} reason={}",
                messageId, message.getCorrelationId(), reason);
        
        return message;
    }

    /**
     * Marks a message as under investigation.
     *
     * @param messageId the message ID
     * @param notes investigation notes
     * @return the updated message
     */
    public DltMessage markInvestigating(String messageId, String notes) {
        DltMessage message = repository.findById(messageId)
                .orElseThrow(() -> new IllegalArgumentException("Message not found: " + messageId));

        message.setStatus(DltMessage.DltMessageStatus.INVESTIGATING);
        message.setNotes(notes);
        
        repository.save(message);
        
        log.info("Message marked for investigation: id={} correlationId={}",
                messageId, message.getCorrelationId());
        
        return message;
    }

    private String determineTargetTopic(DltMessage message, ReplayOptions options) {
        if (options.targetTopic() != null) {
            return options.targetTopic();
        }
        // Default to main topic
        return message.getTopic();
    }

    private RecordHeaders buildReplayHeaders(DltMessage message, String replayId, ReplayOptions options) {
        RecordHeaders headers = new RecordHeaders();

        // Copy original headers
        for (var entry : message.getHeaders().entrySet()) {
            headers.add(new RecordHeader(entry.getKey(), entry.getValue().getBytes(StandardCharsets.UTF_8)));
        }

        // Add replay headers
        headers.add(new RecordHeader(RetryHeaders.REPLAY_ID, replayId.getBytes(StandardCharsets.UTF_8)));
        headers.add(new RecordHeader(RetryHeaders.REPLAY_TIMESTAMP, 
                Instant.now().toString().getBytes(StandardCharsets.UTF_8)));
        headers.add(new RecordHeader(RetryHeaders.REPLAY_REASON, 
                options.reason().getBytes(StandardCharsets.UTF_8)));
        
        if (options.replayedBy() != null) {
            headers.add(new RecordHeader(RetryHeaders.REPLAY_BY, 
                    options.replayedBy().getBytes(StandardCharsets.UTF_8)));
        }
        
        headers.add(new RecordHeader(RetryHeaders.ORIGINAL_DLT_OFFSET, 
                String.valueOf(message.getOffset()).getBytes(StandardCharsets.UTF_8)));

        // Reset retry count if requested
        if (options.resetRetryCount()) {
            headers.add(new RecordHeader(RetryHeaders.RETRY_COUNT, "0".getBytes(StandardCharsets.UTF_8)));
            headers.add(new RecordHeader(RetryHeaders.CURRENT_TIER, "0".getBytes(StandardCharsets.UTF_8)));
        }

        return headers;
    }

    /**
     * Options for replaying a message.
     */
    public record ReplayOptions(
            String targetTopic,
            String reason,
            String replayedBy,
            boolean resetRetryCount,
            String modifiedPayload
    ) {
        public static ReplayOptions manual(String replayedBy) {
            return new ReplayOptions(null, "manual", replayedBy, true, null);
        }

        public static ReplayOptions auto(String reason) {
            return new ReplayOptions(null, reason, "system", true, null);
        }

        public static ReplayOptions fixDeployed(String replayedBy) {
            return new ReplayOptions(null, "fix-deployed", replayedBy, true, null);
        }
    }

    /**
     * Result of a replay operation.
     */
    public record ReplayResult(
            String messageId,
            String replayId,
            String targetTopic,
            int partition,
            long offset,
            boolean success,
            String error
    ) {}
}
