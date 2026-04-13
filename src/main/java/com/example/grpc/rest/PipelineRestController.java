package com.example.grpc.rest;

import com.example.grpc.pipeline.EventKafkaProducer;
import com.example.grpc.pipeline.SensorEventDto;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * REST endpoints for the pipeline ingestion path.
 * Events are published to Kafka topic "events-rest".
 */
@RestController
@RequestMapping("/api/pipeline")
public class PipelineRestController {

    private final EventKafkaProducer kafkaProducer;

    public PipelineRestController(EventKafkaProducer kafkaProducer) {
        this.kafkaProducer = kafkaProducer;
    }

    // ─────────────────────────────────────────────────
    // Batch ingest: POST /api/pipeline/ingest
    // Accepts JSON array of sensor events → Kafka
    // ─────────────────────────────────────────────────
    @PostMapping("/ingest")
    public Map<String, Object> ingestBatch(@RequestBody List<SensorEventDto> events) {
        int count = 0;
        for (SensorEventDto event : events) {
            event.setSource("rest");
            kafkaProducer.publishRest(event);
            count++;
        }
        kafkaProducer.flush();

        return Map.of(
                "events_received", count,
                "topic", EventKafkaProducer.TOPIC_REST,
                "status", "OK"
        );
    }

    // ─────────────────────────────────────────────────
    // Single ingest: POST /api/pipeline/ingest-single
    // ─────────────────────────────────────────────────
    @PostMapping("/ingest-single")
    public Map<String, Object> ingestSingle(@RequestBody SensorEventDto event) {
        event.setSource("rest");
        kafkaProducer.publishRest(event);
        kafkaProducer.flush();

        return Map.of(
                "event_id", event.getEventId(),
                "topic", EventKafkaProducer.TOPIC_REST,
                "status", "OK"
        );
    }
}
