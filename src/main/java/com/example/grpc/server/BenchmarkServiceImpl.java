package com.example.grpc.server;

import com.example.grpc.pipeline.EventKafkaProducer;
import com.example.grpc.pipeline.SensorEventDto;
import com.example.grpc.proto.*;
import com.google.protobuf.ByteString;
import io.grpc.stub.StreamObserver;

import java.util.Random;

/**
 * Implements all 4 gRPC communication patterns for benchmarking
 * PLUS the pipeline streaming RPC that forwards to Kafka.
 */
public class BenchmarkServiceImpl extends BenchmarkServiceGrpc.BenchmarkServiceImplBase {

    private static final Random RANDOM = new Random();

    private final EventKafkaProducer kafkaProducer;

    /**
     * Constructor accepting an optional Kafka producer for pipeline mode.
     * Pass null if running benchmark-only mode (no Kafka).
     */
    public BenchmarkServiceImpl(EventKafkaProducer kafkaProducer) {
        this.kafkaProducer = kafkaProducer;
    }

    public BenchmarkServiceImpl() {
        this(null);
    }

    // ─────────────────────────────────────────────────
    // 1) UNARY — Simple request-response
    // ─────────────────────────────────────────────────
    @Override
    public void unary(DataRequest request, StreamObserver<DataResponse> responseObserver) {
        DataResponse response = DataResponse.newBuilder()
                .setRequestId(request.getRequestId())
                .setItemsProcessed(1)
                .setPayload("Echo: " + request.getPayload())
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    // ─────────────────────────────────────────────────
    // 2) SERVER STREAMING — Server sends stream of data chunks
    // ─────────────────────────────────────────────────
    @Override
    public void serverStream(DataRequest request, StreamObserver<DataChunk> responseObserver) {
        int numItems = request.getNumItems();
        byte[] chunkData = new byte[1024]; // 1KB per chunk

        for (int i = 0; i < numItems; i++) {
            RANDOM.nextBytes(chunkData);
            DataChunk chunk = DataChunk.newBuilder()
                    .setChunkId(i)
                    .setData(ByteString.copyFrom(chunkData))
                    .setTimestamp(System.nanoTime())
                    .build();
            responseObserver.onNext(chunk);
        }

        responseObserver.onCompleted();
    }

    // ─────────────────────────────────────────────────
    // 3) CLIENT STREAMING — Client uploads chunks, server returns summary
    // ─────────────────────────────────────────────────
    @Override
    public StreamObserver<DataChunk> clientStream(StreamObserver<DataResponse> responseObserver) {
        return new StreamObserver<>() {
            int count = 0;
            long totalBytes = 0;

            @Override
            public void onNext(DataChunk chunk) {
                count++;
                totalBytes += chunk.getData().size();
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("ClientStream error: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                DataResponse response = DataResponse.newBuilder()
                        .setRequestId("client-stream-summary")
                        .setItemsProcessed(count)
                        .setPayload("Received " + totalBytes + " bytes in " + count + " chunks")
                        .build();
                responseObserver.onNext(response);
                responseObserver.onCompleted();
            }
        };
    }

    // ─────────────────────────────────────────────────
    // 4) BIDIRECTIONAL STREAMING — Real-time exchange
    // ─────────────────────────────────────────────────
    @Override
    public StreamObserver<DataChunk> biDirectionalStream(StreamObserver<DataChunk> responseObserver) {
        return new StreamObserver<>() {
            @Override
            public void onNext(DataChunk chunk) {
                // Echo each chunk back with a server timestamp
                DataChunk reply = DataChunk.newBuilder()
                        .setChunkId(chunk.getChunkId())
                        .setData(chunk.getData())
                        .setTimestamp(System.nanoTime())
                        .build();
                responseObserver.onNext(reply);
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("BiDiStream error: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                responseObserver.onCompleted();
            }
        };
    }

    // ─────────────────────────────────────────────────
    // 5) PIPELINE — Client streams sensor events → Kafka
    // ─────────────────────────────────────────────────
    @Override
    public StreamObserver<SensorEvent> streamEvents(StreamObserver<PipelineResponse> responseObserver) {
        return new StreamObserver<>() {
            int count = 0;

            @Override
            public void onNext(SensorEvent event) {
                count++;

                if (kafkaProducer != null) {
                    // Convert Protobuf → DTO → Kafka
                    SensorEventDto dto = new SensorEventDto(
                            event.getEventId(),
                            event.getSource(),
                            event.getSensorId(),
                            event.getTemperature(),
                            event.getHumidity(),
                            event.getTimestamp()
                    );
                    kafkaProducer.publishGrpc(dto);
                }
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("StreamEvents error: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                if (kafkaProducer != null) {
                    kafkaProducer.flush();
                }

                PipelineResponse response = PipelineResponse.newBuilder()
                        .setEventsReceived(count)
                        .setStatus("OK — " + count + " events published to Kafka topic '" +
                                   EventKafkaProducer.TOPIC_GRPC + "'")
                        .build();
                responseObserver.onNext(response);
                responseObserver.onCompleted();
            }
        };
    }
}
