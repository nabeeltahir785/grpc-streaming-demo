package com.example.grpc.server;

import io.grpc.Server;
import io.grpc.ServerBuilder;

public class GrpcServer {

    public static void main(String[] args) throws Exception {
        int port = 9090;

        Server server = ServerBuilder
                .forPort(port)
                .addService(new ServerStreamingServiceImpl())
                .addService(new ClientStreamingServiceImpl())
                .addService(new ChatServiceImpl())
                .build();

        System.out.println("Starting gRPC server on port " + port + "...");
        server.start();
        System.out.println("gRPC server started.");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down gRPC server...");
            server.shutdown();
            System.out.println("Server shut down.");
        }));

        server.awaitTermination();
    }
}
