package com.example.grpc.rest;

import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * REST endpoints equivalent to the 4 gRPC patterns for side-by-side benchmarking.
 */
@RestController
@RequestMapping("/api/benchmark")
public class BenchmarkRestController {

    private static final Random RANDOM = new Random();

    // ─────────────────────────────────────────────────
    // 1) UNARY equivalent: POST /api/benchmark/unary
    // ─────────────────────────────────────────────────
    @PostMapping("/unary")
    public DataResponseDto unary(@RequestBody DataRequestDto request) {
        return new DataResponseDto(
                request.getRequestId(),
                1,
                "Echo: " + request.getPayload()
        );
    }

    // ─────────────────────────────────────────────────
    // 2) SERVER STREAMING equivalent: GET /api/benchmark/server-stream?numItems=N
    //    Returns all chunks in a single JSON array (no true streaming in REST)
    // ─────────────────────────────────────────────────
    @GetMapping("/server-stream")
    public List<DataChunkDto> serverStream(@RequestParam("numItems") int numItems) {
        List<DataChunkDto> chunks = new ArrayList<>(numItems);
        byte[] chunkData = new byte[1024]; // 1KB per chunk

        for (int i = 0; i < numItems; i++) {
            RANDOM.nextBytes(chunkData);
            chunks.add(new DataChunkDto(i, chunkData.clone(), System.nanoTime()));
        }

        return chunks;
    }

    // ─────────────────────────────────────────────────
    // 3) CLIENT STREAMING equivalent: POST /api/benchmark/client-stream
    //    Accepts all chunks in a single JSON array
    // ─────────────────────────────────────────────────
    @PostMapping("/client-stream")
    public DataResponseDto clientStream(@RequestBody List<DataChunkDto> chunks) {
        long totalBytes = 0;
        for (DataChunkDto chunk : chunks) {
            if (chunk.getData() != null) {
                totalBytes += chunk.getData().length;
            }
        }

        return new DataResponseDto(
                "client-stream-summary",
                chunks.size(),
                "Received " + totalBytes + " bytes in " + chunks.size() + " chunks"
        );
    }

    // ─────────────────────────────────────────────────
    // 4) BIDI STREAMING equivalent: POST /api/benchmark/bidi-stream
    //    Accepts JSON array, returns JSON array (no true bidirectional in REST)
    // ─────────────────────────────────────────────────
    @PostMapping("/bidi-stream")
    public List<DataChunkDto> bidiStream(@RequestBody List<DataChunkDto> chunks) {
        List<DataChunkDto> responses = new ArrayList<>(chunks.size());

        for (DataChunkDto chunk : chunks) {
            responses.add(new DataChunkDto(
                    chunk.getChunkId(),
                    chunk.getData(),
                    System.nanoTime()
            ));
        }

        return responses;
    }
}
