package com.example.grpc.pipeline;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.Future;

/**
 * Shared Kafka producer for publishing sensor events.
 * Used by both gRPC server and REST server.
 */
public class EventKafkaProducer implements AutoCloseable {

    public static final String TOPIC_GRPC = "events-grpc";
    public static final String TOPIC_REST = "events-rest";

    private final KafkaProducer<String, String> producer;

    public EventKafkaProducer(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "5");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "16384");

        this.producer = new KafkaProducer<>(props);
        System.out.println("  ✓ Kafka producer initialized (bootstrap: " + bootstrapServers + ")");
    }

    /**
     * Publish a sensor event to the specified Kafka topic.
     */
    public Future<RecordMetadata> publish(String topic, SensorEventDto event) {
        String json = EventSerializer.toJson(event);
        ProducerRecord<String, String> record = new ProducerRecord<>(
                topic, event.getEventId(), json);
        return producer.send(record);
    }

    /**
     * Publish to the gRPC topic.
     */
    public Future<RecordMetadata> publishGrpc(SensorEventDto event) {
        return publish(TOPIC_GRPC, event);
    }

    /**
     * Publish to the REST topic.
     */
    public Future<RecordMetadata> publishRest(SensorEventDto event) {
        return publish(TOPIC_REST, event);
    }

    /**
     * Flush all pending records.
     */
    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        producer.close();
        System.out.println("  ✓ Kafka producer closed.");
    }
}
