package com.example.kafka.retry.admin.controller;

import com.example.kafka.retry.admin.model.DltMessage;
import com.example.kafka.retry.admin.repository.DltMessageRepository;
import com.example.kafka.retry.admin.service.DltReplayService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * REST API for managing Dead Letter Topic messages.
 */
@RestController
@RequestMapping("/api/v1/dlt")
public class DltAdminController {

    private static final Logger log = LoggerFactory.getLogger(DltAdminController.class);

    private final DltMessageRepository repository;
    private final DltReplayService replayService;

    public DltAdminController(DltMessageRepository repository, DltReplayService replayService) {
        this.repository = repository;
        this.replayService = replayService;
    }

    /**
     * Lists DLT messages with optional filtering.
     */
    @GetMapping("/messages")
    public ResponseEntity<List<DltMessage>> listMessages(
            @RequestParam(required = false) String topic,
            @RequestParam(required = false) DltMessage.DltMessageStatus status,
            @RequestParam(required = false) Instant from,
            @RequestParam(required = false) Instant to,
            @RequestParam(defaultValue = "100") int limit) {

        List<DltMessage> messages;
        
        if (topic != null && status != null) {
            messages = repository.findByTopicAndStatus(topic, status, limit);
        } else if (topic != null && from != null && to != null) {
            messages = repository.findByTopicAndTimeRange(topic, from, to, limit);
        } else if (topic != null) {
            messages = repository.findByTopicAndStatus(topic, DltMessage.DltMessageStatus.PENDING, limit);
        } else {
            // Return empty if no topic specified (avoid returning all messages)
            return ResponseEntity.badRequest().build();
        }

        return ResponseEntity.ok(messages);
    }

    /**
     * Gets a single DLT message by ID.
     */
    @GetMapping("/messages/{id}")
    public ResponseEntity<DltMessage> getMessage(@PathVariable String id) {
        return repository.findById(id)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    /**
     * Gets a DLT message by correlation ID.
     */
    @GetMapping("/messages/by-correlation/{correlationId}")
    public ResponseEntity<DltMessage> getByCorrelationId(@PathVariable String correlationId) {
        return repository.findByCorrelationId(correlationId)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    /**
     * Replays a single message from DLT.
     */
    @PostMapping("/messages/{id}/replay")
    public ResponseEntity<DltReplayService.ReplayResult> replayMessage(
            @PathVariable String id,
            @Valid @RequestBody ReplayRequest request) {

        log.info("Replay requested: id={} target={} reason={} by={}",
                id, request.targetTopic, request.reason, request.replayedBy);

        DltReplayService.ReplayOptions options = new DltReplayService.ReplayOptions(
                request.targetTopic,
                request.reason != null ? request.reason : "manual",
                request.replayedBy,
                request.resetRetryCount != null ? request.resetRetryCount : true,
                request.modifiedPayload
        );

        try {
            DltReplayService.ReplayResult result = replayService.replay(id, options).join();
            return ResponseEntity.ok(result);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.notFound().build();
        } catch (IllegalStateException e) {
            return ResponseEntity.badRequest().body(new DltReplayService.ReplayResult(
                    id, null, null, -1, -1, false, e.getMessage()
            ));
        }
    }

    /**
     * Replays multiple messages in batch.
     */
    @PostMapping("/messages/replay-batch")
    public ResponseEntity<List<DltReplayService.ReplayResult>> replayBatch(
            @Valid @RequestBody BatchReplayRequest request) {

        log.info("Batch replay requested: count={} target={} by={}",
                request.ids.size(), request.targetTopic, request.replayedBy);

        DltReplayService.ReplayOptions options = new DltReplayService.ReplayOptions(
                request.targetTopic,
                request.reason != null ? request.reason : "batch-manual",
                request.replayedBy,
                request.resetRetryCount != null ? request.resetRetryCount : true,
                null
        );

        List<DltReplayService.ReplayResult> results = replayService.replayBatch(request.ids, options);
        return ResponseEntity.ok(results);
    }

    /**
     * Discards a message.
     */
    @PostMapping("/messages/{id}/discard")
    public ResponseEntity<DltMessage> discardMessage(
            @PathVariable String id,
            @Valid @RequestBody DiscardRequest request) {

        log.info("Discard requested: id={} reason={} by={}",
                id, request.reason, request.discardedBy);

        try {
            DltMessage message = replayService.discard(id, request.reason, request.discardedBy);
            return ResponseEntity.ok(message);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.notFound().build();
        }
    }

    /**
     * Marks a message for investigation.
     */
    @PostMapping("/messages/{id}/investigate")
    public ResponseEntity<DltMessage> investigateMessage(
            @PathVariable String id,
            @RequestBody(required = false) InvestigateRequest request) {

        String notes = request != null ? request.notes : null;
        log.info("Investigation started: id={} notes={}", id, notes);

        try {
            DltMessage message = replayService.markInvestigating(id, notes);
            return ResponseEntity.ok(message);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.notFound().build();
        }
    }

    /**
     * Gets statistics for a topic.
     */
    @GetMapping("/stats/{topic}")
    public ResponseEntity<DltMessageRepository.DltTopicStats> getStats(@PathVariable String topic) {
        DltMessageRepository.DltTopicStats stats = repository.getStatsByTopic(topic);
        return ResponseEntity.ok(stats);
    }

    /**
     * Gets statistics for all topics.
     */
    @GetMapping("/stats")
    public ResponseEntity<Map<String, DltMessageRepository.DltTopicStats>> getAllStats(
            @RequestParam List<String> topics) {
        
        Map<String, DltMessageRepository.DltTopicStats> stats = new java.util.HashMap<>();
        for (String topic : topics) {
            stats.put(topic, repository.getStatsByTopic(topic));
        }
        return ResponseEntity.ok(stats);
    }

    // Request DTOs

    public static class ReplayRequest {
        public String targetTopic;
        public String reason;
        @NotBlank
        public String replayedBy;
        public Boolean resetRetryCount;
        public String modifiedPayload;
    }

    public static class BatchReplayRequest {
        @NotEmpty
        public List<String> ids;
        public String targetTopic;
        public String reason;
        @NotBlank
        public String replayedBy;
        public Boolean resetRetryCount;
    }

    public static class DiscardRequest {
        @NotBlank
        public String reason;
        @NotBlank
        public String discardedBy;
    }

    public static class InvestigateRequest {
        public String notes;
    }
}
