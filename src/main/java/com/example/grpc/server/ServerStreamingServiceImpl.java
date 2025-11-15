package com.example.grpc.server;

import com.example.grpc.proto.NumberRequest;
import com.example.grpc.proto.NumberResponse;
import com.example.grpc.proto.ServerStreamingServiceGrpc;
import io.grpc.stub.StreamObserver;

public class ServerStreamingServiceImpl extends ServerStreamingServiceGrpc.ServerStreamingServiceImplBase {

    @Override
    public void generateNumbers(NumberRequest req, StreamObserver<NumberResponse> responseObserver) {
        int start = req.getStart();
        int end = req.getEnd();

        for (int i = start; i <= end; i++) {
            NumberResponse response = NumberResponse.newBuilder()
                    .setNumber(i)
                    .build();
            responseObserver.onNext(response);
            try {
                Thread.sleep(300); // just to see streaming effect
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        responseObserver.onCompleted();
    }
}
