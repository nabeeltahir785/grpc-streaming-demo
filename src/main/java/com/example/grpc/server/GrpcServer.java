package com.example.grpc.server;

import com.example.grpc.pipeline.EventKafkaProducer;
import io.grpc.Server;
import io.grpc.ServerBuilder;

public class GrpcServer {

    private static final String KAFKA_BOOTSTRAP = System.getProperty("kafka.bootstrap", "localhost:9092");

    public static void main(String[] args) throws Exception {
        int port = 9090;

        // Initialize Kafka producer for the pipeline
        EventKafkaProducer kafkaProducer = null;
        try {
            kafkaProducer = new EventKafkaProducer(KAFKA_BOOTSTRAP);
        } catch (Exception e) {
            System.out.println("  ⚠ Kafka producer init failed (pipeline disabled): " + e.getMessage());
            System.out.println("  ⚠ Benchmark-only mode — StreamEvents RPC will not forward to Kafka.");
        }

        Server server = ServerBuilder
                .forPort(port)
                .addService(new BenchmarkServiceImpl(kafkaProducer))
                .build();

        System.out.println("═══════════════════════════════════════");
        System.out.println("  gRPC Benchmark + Pipeline Server");
        System.out.println("  Port: " + port);
        System.out.println("  Kafka: " + KAFKA_BOOTSTRAP);
        System.out.println("  Services: BenchmarkService (5 RPCs)");
        System.out.println("═══════════════════════════════════════");

        server.start();
        System.out.println("  ✓ gRPC server started successfully.");

        final EventKafkaProducer producerRef = kafkaProducer;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n  Shutting down gRPC server...");
            server.shutdown();
            if (producerRef != null) producerRef.close();
            System.out.println("  ✓ Server shut down.");
        }));

        server.awaitTermination();
    }
}
