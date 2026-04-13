package com.example.grpc.client;

import com.example.grpc.proto.*;
import com.example.grpc.rest.DataChunkDto;
import com.example.grpc.rest.DataRequestDto;
import com.example.grpc.rest.DataResponseDto;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Comprehensive benchmark client comparing gRPC (Protobuf) vs REST (JSON)
 * across all 4 communication patterns.
 *
 * Measures: Serialization time, Deserialization time, Round-trip latency, Payload size.
 */
public class BenchmarkClient {

    // ─── Configuration ──────────────────────────────
    private static final int WARMUP_ITERATIONS  = 10;
    private static final int MEASURE_ITERATIONS = 100;
    private static final int NUM_STREAM_CHUNKS  = 50;
    private static final int CHUNK_SIZE_BYTES   = 1024;

    private static final String GRPC_HOST = "localhost";
    private static final int    GRPC_PORT = 9090;
    private static final String REST_BASE = "http://localhost:8080/api/benchmark";

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient HTTP_CLIENT = HttpClient.newHttpClient();
    private static final Random RANDOM = new Random(42);

    // ════════════════════════════════════════════════
    //  MAIN
    // ════════════════════════════════════════════════

    public static void main(String[] args) throws Exception {
        System.out.println();
        System.out.println("╔══════════════════════════════════════════════════════════╗");
        System.out.println("║     gRPC vs REST — Performance Benchmark Suite          ║");
        System.out.println("║     Warmup: " + WARMUP_ITERATIONS + " iterations | Measure: " + MEASURE_ITERATIONS + " iterations     ║");
        System.out.println("╚══════════════════════════════════════════════════════════╝");
        System.out.println();

        ManagedChannel channel = ManagedChannelBuilder
                .forAddress(GRPC_HOST, GRPC_PORT)
                .usePlaintext()
                .build();

        try {
            List<BenchmarkResult> grpcResults = new ArrayList<>();
            List<BenchmarkResult> restResults = new ArrayList<>();

            // ── 1) Unary ────────────────────────────
            System.out.println("▸ Benchmarking UNARY pattern...");
            grpcResults.add(benchmarkGrpcUnary(channel));
            restResults.add(benchmarkRestUnary());
            System.out.println("  ✓ Unary complete");

            // ── 2) Server Streaming ─────────────────
            System.out.println("▸ Benchmarking SERVER STREAMING pattern...");
            grpcResults.add(benchmarkGrpcServerStream(channel));
            restResults.add(benchmarkRestServerStream());
            System.out.println("  ✓ Server Streaming complete");

            // ── 3) Client Streaming ─────────────────
            System.out.println("▸ Benchmarking CLIENT STREAMING pattern...");
            grpcResults.add(benchmarkGrpcClientStream(channel));
            restResults.add(benchmarkRestClientStream());
            System.out.println("  ✓ Client Streaming complete");

            // ── 4) Bidi Streaming ───────────────────
            System.out.println("▸ Benchmarking BIDI STREAMING pattern...");
            grpcResults.add(benchmarkGrpcBidiStream(channel));
            restResults.add(benchmarkRestBidiStream());
            System.out.println("  ✓ Bidi Streaming complete");

            // ── Print Results ───────────────────────
            TablePrinter.printComparisonTable(grpcResults, restResults);

        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    // ════════════════════════════════════════════════
    //  gRPC BENCHMARKS
    // ════════════════════════════════════════════════

    // ── 1) Unary ────────────────────────────────────
    private static BenchmarkResult benchmarkGrpcUnary(ManagedChannel channel) {
        BenchmarkServiceGrpc.BenchmarkServiceBlockingStub stub =
                BenchmarkServiceGrpc.newBlockingStub(channel);

        String payload = generatePayload(256);
        DataRequest request = DataRequest.newBuilder()
                .setRequestId("unary-bench")
                .setNumItems(1)
                .setPayload(payload)
                .build();

        // Measure serialization
        long serdeTotal = 0;
        long deserdeTotal = 0;
        byte[] serialized = request.toByteArray();

        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            stub.unary(request);
        }

        List<Double> latencies = new ArrayList<>();
        for (int i = 0; i < MEASURE_ITERATIONS; i++) {
            // Serde
            long s1 = System.nanoTime();
            serialized = request.toByteArray();
            serdeTotal += (System.nanoTime() - s1);

            // Latency
            long start = System.nanoTime();
            DataResponse resp = stub.unary(request);
            double latencyMs = (System.nanoTime() - start) / 1_000_000.0;
            latencies.add(latencyMs);

            // Deserde
            long d1 = System.nanoTime();
            try { DataResponse.parseFrom(resp.toByteArray()); } catch (Exception ignored) {}
            deserdeTotal += (System.nanoTime() - d1);
        }

        return buildResult("gRPC", "Unary", latencies, serdeTotal, deserdeTotal,
                serialized.length, MEASURE_ITERATIONS);
    }

    // ── 2) Server Streaming ─────────────────────────
    private static BenchmarkResult benchmarkGrpcServerStream(ManagedChannel channel) {
        BenchmarkServiceGrpc.BenchmarkServiceBlockingStub stub =
                BenchmarkServiceGrpc.newBlockingStub(channel);

        DataRequest request = DataRequest.newBuilder()
                .setRequestId("server-stream-bench")
                .setNumItems(NUM_STREAM_CHUNKS)
                .setPayload("")
                .build();

        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            Iterator<DataChunk> it = stub.serverStream(request);
            while (it.hasNext()) it.next();
        }

        List<Double> latencies = new ArrayList<>();
        long serdeTotal = 0, deserdeTotal = 0;
        long lastPayloadSize = 0;

        for (int i = 0; i < MEASURE_ITERATIONS; i++) {
            long s1 = System.nanoTime();
            byte[] reqBytes = request.toByteArray();
            serdeTotal += (System.nanoTime() - s1);

            long start = System.nanoTime();
            Iterator<DataChunk> it = stub.serverStream(request);
            long totalSize = reqBytes.length;
            while (it.hasNext()) {
                DataChunk chunk = it.next();
                totalSize += chunk.getSerializedSize();

                long d1 = System.nanoTime();
                try { DataChunk.parseFrom(chunk.toByteArray()); } catch (Exception ignored) {}
                deserdeTotal += (System.nanoTime() - d1);
            }
            double latencyMs = (System.nanoTime() - start) / 1_000_000.0;
            latencies.add(latencyMs);
            lastPayloadSize = totalSize;
        }

        return buildResult("gRPC", "Server Stream", latencies, serdeTotal, deserdeTotal,
                lastPayloadSize, MEASURE_ITERATIONS);
    }

    // ── 3) Client Streaming ─────────────────────────
    private static BenchmarkResult benchmarkGrpcClientStream(ManagedChannel channel) throws InterruptedException {
        BenchmarkServiceGrpc.BenchmarkServiceStub asyncStub =
                BenchmarkServiceGrpc.newStub(channel);

        byte[] chunkData = new byte[CHUNK_SIZE_BYTES];
        RANDOM.nextBytes(chunkData);

        // Warmup
        for (int w = 0; w < WARMUP_ITERATIONS; w++) {
            CountDownLatch latch = new CountDownLatch(1);
            StreamObserver<DataChunk> reqObserver = asyncStub.clientStream(
                    new NoOpResponseObserver<>(latch));
            for (int i = 0; i < NUM_STREAM_CHUNKS; i++) {
                reqObserver.onNext(DataChunk.newBuilder()
                        .setChunkId(i).setData(ByteString.copyFrom(chunkData))
                        .setTimestamp(System.nanoTime()).build());
            }
            reqObserver.onCompleted();
            latch.await(10, TimeUnit.SECONDS);
        }

        // Measure
        List<Double> latencies = new ArrayList<>();
        long serdeTotal = 0, deserdeTotal = 0;
        DataChunk sample = DataChunk.newBuilder()
                .setChunkId(0).setData(ByteString.copyFrom(chunkData))
                .setTimestamp(System.nanoTime()).build();
        long payloadSize = (long) sample.getSerializedSize() * NUM_STREAM_CHUNKS;

        for (int m = 0; m < MEASURE_ITERATIONS; m++) {
            CountDownLatch latch = new CountDownLatch(1);
            final long[] deserdeCapture = {0};

            long start = System.nanoTime();
            StreamObserver<DataChunk> reqObserver = asyncStub.clientStream(
                    new StreamObserver<>() {
                        @Override public void onNext(DataResponse resp) {
                            long d1 = System.nanoTime();
                            try { DataResponse.parseFrom(resp.toByteArray()); } catch (Exception ignored) {}
                            deserdeCapture[0] += (System.nanoTime() - d1);
                        }
                        @Override public void onError(Throwable t) { latch.countDown(); }
                        @Override public void onCompleted() { latch.countDown(); }
                    });

            for (int i = 0; i < NUM_STREAM_CHUNKS; i++) {
                long s1 = System.nanoTime();
                DataChunk chunk = DataChunk.newBuilder()
                        .setChunkId(i).setData(ByteString.copyFrom(chunkData))
                        .setTimestamp(System.nanoTime()).build();
                chunk.toByteArray(); // force serialization
                serdeTotal += (System.nanoTime() - s1);
                reqObserver.onNext(chunk);
            }
            reqObserver.onCompleted();
            latch.await(10, TimeUnit.SECONDS);

            double latencyMs = (System.nanoTime() - start) / 1_000_000.0;
            latencies.add(latencyMs);
            deserdeTotal += deserdeCapture[0];
        }

        return buildResult("gRPC", "Client Stream", latencies, serdeTotal, deserdeTotal,
                payloadSize, MEASURE_ITERATIONS);
    }

    // ── 4) Bidi Streaming ───────────────────────────
    private static BenchmarkResult benchmarkGrpcBidiStream(ManagedChannel channel) throws InterruptedException {
        BenchmarkServiceGrpc.BenchmarkServiceStub asyncStub =
                BenchmarkServiceGrpc.newStub(channel);

        byte[] chunkData = new byte[CHUNK_SIZE_BYTES];
        RANDOM.nextBytes(chunkData);

        // Warmup
        for (int w = 0; w < WARMUP_ITERATIONS; w++) {
            CountDownLatch latch = new CountDownLatch(1);
            StreamObserver<DataChunk> reqObserver = asyncStub.biDirectionalStream(
                    new NoOpResponseObserver<>(latch));
            for (int i = 0; i < NUM_STREAM_CHUNKS; i++) {
                reqObserver.onNext(DataChunk.newBuilder()
                        .setChunkId(i).setData(ByteString.copyFrom(chunkData))
                        .setTimestamp(System.nanoTime()).build());
            }
            reqObserver.onCompleted();
            latch.await(10, TimeUnit.SECONDS);
        }

        // Measure
        List<Double> latencies = new ArrayList<>();
        long serdeTotal = 0, deserdeTotal = 0;
        DataChunk sample = DataChunk.newBuilder()
                .setChunkId(0).setData(ByteString.copyFrom(chunkData))
                .setTimestamp(System.nanoTime()).build();
        long payloadSize = (long) sample.getSerializedSize() * NUM_STREAM_CHUNKS * 2; // both directions

        for (int m = 0; m < MEASURE_ITERATIONS; m++) {
            CountDownLatch latch = new CountDownLatch(1);
            final long[] deserdeCapture = {0};

            long start = System.nanoTime();
            StreamObserver<DataChunk> reqObserver = asyncStub.biDirectionalStream(
                    new StreamObserver<>() {
                        @Override public void onNext(DataChunk val) {
                            long d1 = System.nanoTime();
                            try { DataChunk.parseFrom(val.toByteArray()); } catch (Exception ignored) {}
                            deserdeCapture[0] += (System.nanoTime() - d1);
                        }
                        @Override public void onError(Throwable t) { latch.countDown(); }
                        @Override public void onCompleted() { latch.countDown(); }
                    });

            for (int i = 0; i < NUM_STREAM_CHUNKS; i++) {
                long s1 = System.nanoTime();
                DataChunk chunk = DataChunk.newBuilder()
                        .setChunkId(i).setData(ByteString.copyFrom(chunkData))
                        .setTimestamp(System.nanoTime()).build();
                chunk.toByteArray();
                serdeTotal += (System.nanoTime() - s1);
                reqObserver.onNext(chunk);
            }
            reqObserver.onCompleted();
            latch.await(10, TimeUnit.SECONDS);

            double latencyMs = (System.nanoTime() - start) / 1_000_000.0;
            latencies.add(latencyMs);
            deserdeTotal += deserdeCapture[0];
        }

        return buildResult("gRPC", "Bidi Stream", latencies, serdeTotal, deserdeTotal,
                payloadSize, MEASURE_ITERATIONS);
    }

    // ════════════════════════════════════════════════
    //  REST BENCHMARKS
    // ════════════════════════════════════════════════

    // ── 1) Unary ────────────────────────────────────
    private static BenchmarkResult benchmarkRestUnary() throws Exception {
        DataRequestDto dto = new DataRequestDto("unary-bench", 1, generatePayload(256));

        // Warmup
        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            postJson(REST_BASE + "/unary", MAPPER.writeValueAsString(dto));
        }

        List<Double> latencies = new ArrayList<>();
        long serdeTotal = 0, deserdeTotal = 0;
        byte[] serialized = null;

        for (int i = 0; i < MEASURE_ITERATIONS; i++) {
            long s1 = System.nanoTime();
            serialized = MAPPER.writeValueAsBytes(dto);
            serdeTotal += (System.nanoTime() - s1);

            long start = System.nanoTime();
            String body = postJson(REST_BASE + "/unary", new String(serialized));
            double latencyMs = (System.nanoTime() - start) / 1_000_000.0;
            latencies.add(latencyMs);

            long d1 = System.nanoTime();
            MAPPER.readValue(body, DataResponseDto.class);
            deserdeTotal += (System.nanoTime() - d1);
        }

        return buildResult("REST", "Unary", latencies, serdeTotal, deserdeTotal,
                serialized != null ? serialized.length : 0, MEASURE_ITERATIONS);
    }

    // ── 2) Server Streaming ─────────────────────────
    private static BenchmarkResult benchmarkRestServerStream() throws Exception {
        String url = REST_BASE + "/server-stream?numItems=" + NUM_STREAM_CHUNKS;

        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            getJson(url);
        }

        List<Double> latencies = new ArrayList<>();
        long serdeTotal = 0, deserdeTotal = 0;
        long lastPayloadSize = 0;

        for (int i = 0; i < MEASURE_ITERATIONS; i++) {
            long start = System.nanoTime();
            String body = getJson(url);
            double latencyMs = (System.nanoTime() - start) / 1_000_000.0;
            latencies.add(latencyMs);
            lastPayloadSize = body.getBytes().length;

            long d1 = System.nanoTime();
            MAPPER.readValue(body, new TypeReference<List<DataChunkDto>>() {});
            deserdeTotal += (System.nanoTime() - d1);
        }

        return buildResult("REST", "Server Stream", latencies, serdeTotal, deserdeTotal,
                lastPayloadSize, MEASURE_ITERATIONS);
    }

    // ── 3) Client Streaming ─────────────────────────
    private static BenchmarkResult benchmarkRestClientStream() throws Exception {
        byte[] chunkData = new byte[CHUNK_SIZE_BYTES];
        RANDOM.nextBytes(chunkData);

        List<DataChunkDto> chunks = new ArrayList<>();
        for (int i = 0; i < NUM_STREAM_CHUNKS; i++) {
            chunks.add(new DataChunkDto(i, chunkData.clone(), System.nanoTime()));
        }

        // Warmup
        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            postJson(REST_BASE + "/client-stream", MAPPER.writeValueAsString(chunks));
        }

        List<Double> latencies = new ArrayList<>();
        long serdeTotal = 0, deserdeTotal = 0;
        byte[] serialized = null;

        for (int i = 0; i < MEASURE_ITERATIONS; i++) {
            long s1 = System.nanoTime();
            serialized = MAPPER.writeValueAsBytes(chunks);
            serdeTotal += (System.nanoTime() - s1);

            long start = System.nanoTime();
            String body = postJson(REST_BASE + "/client-stream", new String(serialized));
            double latencyMs = (System.nanoTime() - start) / 1_000_000.0;
            latencies.add(latencyMs);

            long d1 = System.nanoTime();
            MAPPER.readValue(body, DataResponseDto.class);
            deserdeTotal += (System.nanoTime() - d1);
        }

        return buildResult("REST", "Client Stream", latencies, serdeTotal, deserdeTotal,
                serialized != null ? serialized.length : 0, MEASURE_ITERATIONS);
    }

    // ── 4) Bidi Streaming ───────────────────────────
    private static BenchmarkResult benchmarkRestBidiStream() throws Exception {
        byte[] chunkData = new byte[CHUNK_SIZE_BYTES];
        RANDOM.nextBytes(chunkData);

        List<DataChunkDto> chunks = new ArrayList<>();
        for (int i = 0; i < NUM_STREAM_CHUNKS; i++) {
            chunks.add(new DataChunkDto(i, chunkData.clone(), System.nanoTime()));
        }

        // Warmup
        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            postJson(REST_BASE + "/bidi-stream", MAPPER.writeValueAsString(chunks));
        }

        List<Double> latencies = new ArrayList<>();
        long serdeTotal = 0, deserdeTotal = 0;
        byte[] serialized = null;
        long lastResponseSize = 0;

        for (int i = 0; i < MEASURE_ITERATIONS; i++) {
            long s1 = System.nanoTime();
            serialized = MAPPER.writeValueAsBytes(chunks);
            serdeTotal += (System.nanoTime() - s1);

            long start = System.nanoTime();
            String body = postJson(REST_BASE + "/bidi-stream", new String(serialized));
            double latencyMs = (System.nanoTime() - start) / 1_000_000.0;
            latencies.add(latencyMs);
            lastResponseSize = body.getBytes().length;

            long d1 = System.nanoTime();
            MAPPER.readValue(body, new TypeReference<List<DataChunkDto>>() {});
            deserdeTotal += (System.nanoTime() - d1);
        }

        // Total payload = request + response
        long totalPayload = (serialized != null ? serialized.length : 0) + lastResponseSize;
        return buildResult("REST", "Bidi Stream", latencies, serdeTotal, deserdeTotal,
                totalPayload, MEASURE_ITERATIONS);
    }

    // ════════════════════════════════════════════════
    //  UTILITIES
    // ════════════════════════════════════════════════

    private static BenchmarkResult buildResult(String protocol, String pattern,
                                                List<Double> latencies,
                                                long serdeNanos, long deserdeNanos,
                                                long payloadBytes, int iterations) {
        Collections.sort(latencies);
        double avg = latencies.stream().mapToDouble(d -> d).average().orElse(0);
        double min = latencies.isEmpty() ? 0 : latencies.get(0);
        double max = latencies.isEmpty() ? 0 : latencies.get(latencies.size() - 1);
        int p99Index = (int) Math.ceil(latencies.size() * 0.99) - 1;
        double p99 = latencies.isEmpty() ? 0 : latencies.get(Math.max(0, p99Index));

        return new BenchmarkResult(protocol, pattern)
                .avgLatencyMs(avg)
                .minLatencyMs(min)
                .maxLatencyMs(max)
                .p99LatencyMs(p99)
                .avgSerdeUs(serdeNanos / 1000.0 / iterations)
                .avgDeserdeUs(deserdeNanos / 1000.0 / iterations)
                .payloadBytes(payloadBytes)
                .iterations(iterations);
    }

    private static String generatePayload(int length) {
        StringBuilder sb = new StringBuilder(length);
        String chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        for (int i = 0; i < length; i++) {
            sb.append(chars.charAt(RANDOM.nextInt(chars.length())));
        }
        return sb.toString();
    }

    private static String postJson(String url, String json) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .build();
        HttpResponse<String> response = HTTP_CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
        return response.body();
    }

    private static String getJson(String url) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .GET()
                .build();
        HttpResponse<String> response = HTTP_CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
        return response.body();
    }

    /**
     * No-op StreamObserver used during warmup phases.
     */
    private static class NoOpResponseObserver<T> implements StreamObserver<T> {
        private final CountDownLatch latch;
        NoOpResponseObserver(CountDownLatch latch) { this.latch = latch; }
        @Override public void onNext(T value) {}
        @Override public void onError(Throwable t) { latch.countDown(); }
        @Override public void onCompleted() { latch.countDown(); }
    }
}
