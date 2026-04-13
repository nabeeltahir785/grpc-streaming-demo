package com.example.grpc.client;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.example.grpc.pipeline.SensorEventDto;
import com.example.grpc.proto.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * End-to-end pipeline verification client.
 *
 * 1. Pushes N sensor events through gRPC streaming → Kafka → Flink → Cassandra
 * 2. Pushes N sensor events through REST batch    → Kafka → Flink → Cassandra
 * 3. Verifies Cassandra rows and prints comparison table
 */
public class PipelineClient {

    private static final int NUM_EVENTS = 500;
    private static final int CASSANDRA_POLL_RETRIES = 20;
    private static final int CASSANDRA_POLL_INTERVAL_MS = 1000;

    private static final String GRPC_HOST = "localhost";
    private static final int GRPC_PORT = 9090;
    private static final String REST_BASE = "http://localhost:8080/api/pipeline";
    private static final String CASSANDRA_HOST = System.getProperty("cassandra.host", "localhost");
    private static final int CASSANDRA_PORT = Integer.parseInt(System.getProperty("cassandra.port", "9042"));

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient HTTP_CLIENT = HttpClient.newHttpClient();
    private static final Random RANDOM = new Random(42);

    public static void main(String[] args) throws Exception {
        System.out.println();
        System.out.println("╔══════════════════════════════════════════════════════════╗");
        System.out.println("║   Pipeline E2E Test: gRPC Stream vs REST Batch           ║");
        System.out.println("║   Events per path: " + NUM_EVENTS + "                                  ║");
        System.out.println("╚══════════════════════════════════════════════════════════╝");
        System.out.println();

        // ── Phase 1: gRPC Pipeline ──────────────────
        System.out.println("▸ Phase 1: Ingesting " + NUM_EVENTS + " events via gRPC streaming...");
        long grpcStart = System.currentTimeMillis();
        int grpcSent = ingestViaGrpc();
        long grpcIngestTime = System.currentTimeMillis() - grpcStart;
        System.out.println("  ✓ gRPC ingestion complete: " + grpcSent + " events in " + grpcIngestTime + " ms");
        System.out.println();

        // ── Phase 2: REST Pipeline ──────────────────
        System.out.println("▸ Phase 2: Ingesting " + NUM_EVENTS + " events via REST batch...");
        long restStart = System.currentTimeMillis();
        int restSent = ingestViaRest();
        long restIngestTime = System.currentTimeMillis() - restStart;
        System.out.println("  ✓ REST ingestion complete: " + restSent + " events in " + restIngestTime + " ms");
        System.out.println();

        // ── Phase 3: Wait for Flink processing ─────
        System.out.println("▸ Phase 3: Waiting for Flink to process events...");
        Thread.sleep(3000); // Initial wait for processing

        // ── Phase 4: Verify Cassandra ───────────────
        System.out.println("▸ Phase 4: Verifying Cassandra records...");
        CassandraStats grpcStats = pollCassandra("grpc", NUM_EVENTS);
        CassandraStats restStats = pollCassandra("rest", NUM_EVENTS);

        // ── Phase 5: Print Results ──────────────────
        printResultTable(grpcSent, restSent, grpcIngestTime, restIngestTime, grpcStats, restStats);
    }

    // ════════════════════════════════════════════════
    //  gRPC INGESTION
    // ════════════════════════════════════════════════

    private static int ingestViaGrpc() throws InterruptedException {
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress(GRPC_HOST, GRPC_PORT)
                .usePlaintext()
                .build();

        try {
            BenchmarkServiceGrpc.BenchmarkServiceStub asyncStub =
                    BenchmarkServiceGrpc.newStub(channel);

            CountDownLatch latch = new CountDownLatch(1);
            final int[] receivedCount = {0};

            StreamObserver<SensorEvent> requestObserver = asyncStub.streamEvents(
                    new StreamObserver<>() {
                        @Override
                        public void onNext(PipelineResponse response) {
                            receivedCount[0] = response.getEventsReceived();
                            System.out.println("    Server acknowledged: " + response.getStatus());
                        }

                        @Override
                        public void onError(Throwable t) {
                            System.err.println("    gRPC error: " + t.getMessage());
                            latch.countDown();
                        }

                        @Override
                        public void onCompleted() {
                            latch.countDown();
                        }
                    });

            // Stream events
            for (int i = 0; i < NUM_EVENTS; i++) {
                SensorEvent event = SensorEvent.newBuilder()
                        .setEventId(UUID.randomUUID().toString())
                        .setSource("grpc")
                        .setSensorId("sensor-" + String.format("%03d", RANDOM.nextInt(50)))
                        .setTemperature(15.0 + RANDOM.nextDouble() * 50.0) // 15-65°C
                        .setHumidity(30.0 + RANDOM.nextDouble() * 50.0)    // 30-80%
                        .setTimestamp(System.currentTimeMillis())
                        .build();
                requestObserver.onNext(event);
            }

            requestObserver.onCompleted();
            latch.await(30, TimeUnit.SECONDS);
            return receivedCount[0];

        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    // ════════════════════════════════════════════════
    //  REST INGESTION
    // ════════════════════════════════════════════════

    private static int ingestViaRest() throws Exception {
        List<SensorEventDto> events = new ArrayList<>();
        for (int i = 0; i < NUM_EVENTS; i++) {
            events.add(new SensorEventDto(
                    UUID.randomUUID().toString(),
                    "rest",
                    "sensor-" + String.format("%03d", RANDOM.nextInt(50)),
                    15.0 + RANDOM.nextDouble() * 50.0,
                    30.0 + RANDOM.nextDouble() * 50.0,
                    System.currentTimeMillis()
            ));
        }

        String json = MAPPER.writeValueAsString(events);
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(REST_BASE + "/ingest"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .build();

        HttpResponse<String> response = HTTP_CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
        System.out.println("    Server response: " + response.body());
        return NUM_EVENTS;
    }

    // ════════════════════════════════════════════════
    //  CASSANDRA VERIFICATION
    // ════════════════════════════════════════════════

    private static CassandraStats pollCassandra(String source, int expected) {
        CassandraStats stats = new CassandraStats();

        try (CqlSession session = CqlSession.builder()
                .addContactPoint(new InetSocketAddress(CASSANDRA_HOST, CASSANDRA_PORT))
                .withLocalDatacenter("datacenter1")
                .withKeyspace("pipeline")
                .build()) {

            for (int attempt = 1; attempt <= CASSANDRA_POLL_RETRIES; attempt++) {
                ResultSet rs = session.execute(
                        "SELECT COUNT(*) FROM sensor_events WHERE source = '" + source + "' ALLOW FILTERING");
                long count = rs.one().getLong(0);
                System.out.printf("    [%s] Poll %d/%d: %d / %d rows%n",
                        source.toUpperCase(), attempt, CASSANDRA_POLL_RETRIES, count, expected);

                if (count >= expected) {
                    stats.rowCount = count;
                    break;
                }

                stats.rowCount = count;
                try { Thread.sleep(CASSANDRA_POLL_INTERVAL_MS); } catch (InterruptedException ignored) {}
            }

            // Collect stats
            ResultSet detailRs = session.execute(
                    "SELECT event_ts, process_ts, anomaly FROM sensor_events WHERE source = '" + source + "' ALLOW FILTERING");

            long totalLatency = 0;
            int processedCount = 0;
            int anomalyCount = 0;

            for (Row row : detailRs) {
                long eventTs = row.getLong("event_ts");
                long processTs = row.getLong("process_ts");
                boolean anomaly = row.getBoolean("anomaly");

                if (processTs > 0) {
                    totalLatency += (processTs - eventTs);
                    processedCount++;
                }
                if (anomaly) anomalyCount++;
            }

            stats.avgE2eLatencyMs = processedCount > 0 ? (double) totalLatency / processedCount : 0;
            stats.processedCount = processedCount;
            stats.anomalyCount = anomalyCount;

        } catch (Exception e) {
            System.err.println("    ✗ Cassandra query failed: " + e.getMessage());
        }

        return stats;
    }

    // ════════════════════════════════════════════════
    //  RESULTS TABLE
    // ════════════════════════════════════════════════

    private static void printResultTable(int grpcSent, int restSent,
                                         long grpcIngestMs, long restIngestMs,
                                         CassandraStats grpcStats, CassandraStats restStats) {
        System.out.println();
        System.out.println("╔═══════════════════════╦══════════════════════════╦══════════════════════════╗");
        System.out.println("║                       ║ gRPC Stream Pipeline     ║ REST Batch Pipeline      ║");
        System.out.println("╠═══════════════════════╬══════════════════════════╬══════════════════════════╣");

        printRow("Events Sent",
                String.valueOf(grpcSent), String.valueOf(restSent));
        printRow("Ingestion Time",
                grpcIngestMs + " ms", restIngestMs + " ms");
        printRow("Throughput",
                String.format("%.0f events/sec", grpcSent * 1000.0 / Math.max(grpcIngestMs, 1)),
                String.format("%.0f events/sec", restSent * 1000.0 / Math.max(restIngestMs, 1)));

        System.out.println("╠═══════════════════════╬══════════════════════════╬══════════════════════════╣");

        printRow("Cassandra Rows",
                grpcStats.rowCount + " / " + grpcSent,
                restStats.rowCount + " / " + restSent);
        printRow("Avg E2E Latency",
                String.format("%.1f ms", grpcStats.avgE2eLatencyMs),
                String.format("%.1f ms", restStats.avgE2eLatencyMs));
        printRow("Processed by Flink",
                String.valueOf(grpcStats.processedCount),
                String.valueOf(restStats.processedCount));
        printRow("Anomalies Detected",
                String.valueOf(grpcStats.anomalyCount),
                String.valueOf(restStats.anomalyCount));

        System.out.println("╠═══════════════════════╬══════════════════════════╬══════════════════════════╣");

        // Advantage calculation
        double latencyAdv = restIngestMs > 0 ? (double) restIngestMs / Math.max(grpcIngestMs, 1) : 0;
        String winner = grpcIngestMs < restIngestMs ? "gRPC" : "REST";
        printRow("Winner (Ingestion)",
                winner.equals("gRPC") ? "◀ WINNER (" + String.format("%.1fx", latencyAdv) + ")" : "",
                winner.equals("REST") ? "◀ WINNER" : "");

        System.out.println("╚═══════════════════════╩══════════════════════════╩══════════════════════════╝");

        System.out.println();
        System.out.println("  Legend:");
        System.out.println("    • Ingestion = Client → Server → Kafka produce (acknowledgment)");
        System.out.println("    • E2E Latency = Event timestamp → Flink process timestamp");
        System.out.println("    • Anomalies = Events with temperature > 50°C");
        System.out.println();
    }

    private static void printRow(String label, String grpcVal, String restVal) {
        System.out.printf("║ %-21s ║ %-24s ║ %-24s ║%n", label, grpcVal, restVal);
    }

    // ── Inner class for Cassandra stats ──
    private static class CassandraStats {
        long rowCount = 0;
        double avgE2eLatencyMs = 0;
        int processedCount = 0;
        int anomalyCount = 0;
    }
}
