package com.example.grpc.server;

import com.example.grpc.proto.ChatMessage;
import com.example.grpc.proto.ChatServiceGrpc;
import io.grpc.stub.StreamObserver;

public class ChatServiceImpl extends ChatServiceGrpc.ChatServiceImplBase {

    @Override
    public StreamObserver<ChatMessage> chat(StreamObserver<ChatMessage> responseObserver) {

        return new StreamObserver<ChatMessage>() {
            @Override
            public void onNext(ChatMessage value) {
                String incoming = value.getMessage();
                System.out.println("Received from client: " + incoming);

                // Simple echo with prefix
                ChatMessage reply = ChatMessage.newBuilder()
                        .setMessage("Server: " + incoming)
                        .build();
                responseObserver.onNext(reply);
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Chat error: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                System.out.println("Client finished chat stream.");
                responseObserver.onCompleted();
            }
        };
    }
}
