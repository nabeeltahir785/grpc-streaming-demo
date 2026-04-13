package com.example.grpc.flink;

import com.example.grpc.pipeline.EventKafkaProducer;
import com.example.grpc.pipeline.SensorEventDto;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Apache Flink streaming job that:
 *   1. Consumes SensorEvent records from Kafka topics (events-grpc, events-rest)
 *   2. Enriches events: sets processed=true, processTimestamp, detects anomalies
 *   3. Sinks enriched events to Cassandra
 *
 * Runs in EMBEDDED mode (LocalStreamEnvironment) — no Flink cluster needed.
 */
public class EventProcessingJob {

    private static final String KAFKA_BOOTSTRAP = System.getProperty("kafka.bootstrap", "localhost:9092");
    private static final String CASSANDRA_HOST = System.getProperty("cassandra.host", "localhost");
    private static final int CASSANDRA_PORT = Integer.parseInt(System.getProperty("cassandra.port", "9042"));

    private static final double ANOMALY_TEMP_THRESHOLD = 50.0;

    public static void main(String[] args) throws Exception {
        System.out.println("═══════════════════════════════════════════════");
        System.out.println("  Flink Event Processing Job (Embedded)");
        System.out.println("  Kafka:     " + KAFKA_BOOTSTRAP);
        System.out.println("  Cassandra: " + CASSANDRA_HOST + ":" + CASSANDRA_PORT);
        System.out.println("  Anomaly threshold: temp > " + ANOMALY_TEMP_THRESHOLD);
        System.out.println("═══════════════════════════════════════════════");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        // ── Kafka Source: both gRPC and REST topics ──
        KafkaSource<SensorEventDto> kafkaSource = KafkaSource.<SensorEventDto>builder()
                .setBootstrapServers(KAFKA_BOOTSTRAP)
                .setTopics(EventKafkaProducer.TOPIC_GRPC, EventKafkaProducer.TOPIC_REST)
                .setGroupId("flink-pipeline-consumer")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new EventDeserializationSchema())
                .build();

        DataStream<SensorEventDto> rawEvents = env.fromSource(
                kafkaSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka Sensor Events"
        );

        // ── Processing: enrich + anomaly detection ──
        DataStream<SensorEventDto> enrichedEvents = rawEvents
                .filter(event -> event != null)
                .map(event -> {
                    event.setProcessed(true);
                    event.setProcessTimestamp(System.currentTimeMillis());

                    // Anomaly detection: temperature above threshold
                    if (event.getTemperature() > ANOMALY_TEMP_THRESHOLD) {
                        event.setAnomaly(true);
                    }

                    return event;
                })
                .name("Enrich & Anomaly Detection");

        // ── Cassandra Sink ──
        enrichedEvents.addSink(new CassandraSinkFunction(CASSANDRA_HOST, CASSANDRA_PORT))
                .name("Cassandra Sink");

        // ── Console logging for monitoring ──
        enrichedEvents.map(event -> {
            String anomalyFlag = event.isAnomaly() ? " 🔥 ANOMALY" : "";
            System.out.printf("  [%s] %s | temp=%.1f | humidity=%.1f%s%n",
                    event.getSource().toUpperCase(),
                    event.getSensorId(),
                    event.getTemperature(),
                    event.getHumidity(),
                    anomalyFlag);
            return event;
        }).name("Console Logger");

        System.out.println("  ✓ Starting Flink job execution...");
        System.out.println();
        env.execute("Sensor Event Pipeline");
    }
}
