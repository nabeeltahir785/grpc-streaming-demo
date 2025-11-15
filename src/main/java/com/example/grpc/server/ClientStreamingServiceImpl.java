package com.example.grpc.server;

import com.example.grpc.proto.AverageRequest;
import com.example.grpc.proto.AverageResponse;
import com.example.grpc.proto.ClientStreamingServiceGrpc;
import io.grpc.stub.StreamObserver;

public class ClientStreamingServiceImpl extends ClientStreamingServiceGrpc.ClientStreamingServiceImplBase {

    @Override
    public StreamObserver<AverageRequest> computeAverage(StreamObserver<AverageResponse> responseObserver) {

        return new StreamObserver<AverageRequest>() {
            double sum = 0;
            int count = 0;

            @Override
            public void onNext(AverageRequest value) {
                sum += value.getNum();
                count++;
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("ClientStreaming error: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                double avg = count == 0 ? 0 : sum / count;
                AverageResponse response = AverageResponse.newBuilder()
                        .setAverage(avg)
                        .build();
                responseObserver.onNext(response);
                responseObserver.onCompleted();
            }
        };
    }
}
