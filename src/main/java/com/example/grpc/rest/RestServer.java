package com.example.grpc.rest;

import com.example.grpc.pipeline.EventKafkaProducer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication(scanBasePackages = "com.example.grpc.rest")
public class RestServer {

    private static final String KAFKA_BOOTSTRAP = System.getProperty("kafka.bootstrap", "localhost:9092");

    public static void main(String[] args) {
        System.out.println("═══════════════════════════════════════");
        System.out.println("  REST Benchmark + Pipeline Server");
        System.out.println("  Port: 8080");
        System.out.println("  Kafka: " + KAFKA_BOOTSTRAP);
        System.out.println("  Endpoints: /api/benchmark/*, /api/pipeline/*");
        System.out.println("═══════════════════════════════════════");

        SpringApplication.run(RestServer.class, args);
    }

    @Bean
    public EventKafkaProducer eventKafkaProducer() {
        try {
            return new EventKafkaProducer(KAFKA_BOOTSTRAP);
        } catch (Exception e) {
            System.out.println("  ⚠ Kafka producer init failed: " + e.getMessage());
            System.out.println("  ⚠ Pipeline endpoints will fail. Benchmark endpoints still work.");
            // Return a no-op producer that won't crash on startup
            return null;
        }
    }
}
