package com.example.grpc.rest;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * JSON-serializable DTO mirroring Protobuf DataChunk.
 * Uses Base64-encoded string for the 'data' field (Jackson handles byte[] as Base64 by default).
 */
public class DataChunkDto {

    @JsonProperty("chunk_id")
    private int chunkId;

    @JsonProperty("data")
    private byte[] data;

    @JsonProperty("timestamp")
    private long timestamp;

    public DataChunkDto() {}

    public DataChunkDto(int chunkId, byte[] data, long timestamp) {
        this.chunkId = chunkId;
        this.data = data;
        this.timestamp = timestamp;
    }

    public int getChunkId() { return chunkId; }
    public void setChunkId(int chunkId) { this.chunkId = chunkId; }

    public byte[] getData() { return data; }
    public void setData(byte[] data) { this.data = data; }

    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
}
