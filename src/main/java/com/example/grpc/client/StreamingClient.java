package com.example.grpc.client;

import com.example.grpc.proto.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class StreamingClient {

    public static void main(String[] args) throws Exception {
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress("localhost", 9090)
                .usePlaintext()
                .build();

        try {
            callServerStreaming(channel);
            callClientStreaming(channel);
            callBiDiStreaming(channel);
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    // ---------- Server Streaming ----------
    private static void callServerStreaming(ManagedChannel channel) {
        System.out.println("=== Server Streaming: GenerateNumbers(1..5) ===");
        ServerStreamingServiceGrpc.ServerStreamingServiceBlockingStub stub =
                ServerStreamingServiceGrpc.newBlockingStub(channel);

        NumberRequest request = NumberRequest.newBuilder()
                .setStart(1)
                .setEnd(5)
                .build();

        stub.generateNumbers(request).forEachRemaining(res -> {
            System.out.println("ServerStreaming received: " + res.getNumber());
        });
        System.out.println();
    }

    // ---------- Client Streaming ----------
    private static void callClientStreaming(ManagedChannel channel) throws InterruptedException {
        System.out.println("=== Client Streaming: ComputeAverage ===");
        ClientStreamingServiceGrpc.ClientStreamingServiceStub asyncStub =
                ClientStreamingServiceGrpc.newStub(channel);

        CountDownLatch latch = new CountDownLatch(1);

        StreamObserver<AverageRequest> requestObserver =
                asyncStub.computeAverage(new StreamObserver<AverageResponse>() {
                    @Override
                    public void onNext(AverageResponse value) {
                        System.out.println("Average received from server: " + value.getAverage());
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.err.println("ClientStreaming error: " + t.getMessage());
                        latch.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        System.out.println("ClientStreaming completed.");
                        latch.countDown();
                    }
                });

        // Send multiple numbers
        double[] nums = {10, 20, 30, 40};
        for (double n : nums) {
            System.out.println("Sending: " + n);
            requestObserver.onNext(AverageRequest.newBuilder().setNum(n).build());
            Thread.sleep(200);
        }

        requestObserver.onCompleted();
        latch.await();
        System.out.println();
    }

    // ---------- Bi-directional Streaming ----------
    private static void callBiDiStreaming(ManagedChannel channel) throws InterruptedException {
        System.out.println("=== BiDi Streaming: Chat ===");
        ChatServiceGrpc.ChatServiceStub asyncStub = ChatServiceGrpc.newStub(channel);

        CountDownLatch latch = new CountDownLatch(1);

        StreamObserver<ChatMessage> requestObserver =
                asyncStub.chat(new StreamObserver<ChatMessage>() {
                    @Override
                    public void onNext(ChatMessage value) {
                        System.out.println("Received from server: " + value.getMessage());
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.err.println("BiDi error: " + t.getMessage());
                        latch.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        System.out.println("BiDi stream completed.");
                        latch.countDown();
                    }
                });

        String[] messages = {
                "Assalamualaikum from client 👋",
                "How are you, gRPC server?",
                "Testing bi-directional streaming",
                "Khuda Hafiz!"
        };

        for (String m : messages) {
            System.out.println("Client sending: " + m);
            requestObserver.onNext(ChatMessage.newBuilder().setMessage(m).build());
            Thread.sleep(300);
        }

        requestObserver.onCompleted();
        latch.await();
        System.out.println();
    }
}
