package com.example.grpc.rest;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * JSON-serializable DTO mirroring Protobuf DataRequest.
 */
public class DataRequestDto {

    @JsonProperty("request_id")
    private String requestId;

    @JsonProperty("num_items")
    private int numItems;

    @JsonProperty("payload")
    private String payload;

    public DataRequestDto() {}

    public DataRequestDto(String requestId, int numItems, String payload) {
        this.requestId = requestId;
        this.numItems = numItems;
        this.payload = payload;
    }

    public String getRequestId() { return requestId; }
    public void setRequestId(String requestId) { this.requestId = requestId; }

    public int getNumItems() { return numItems; }
    public void setNumItems(int numItems) { this.numItems = numItems; }

    public String getPayload() { return payload; }
    public void setPayload(String payload) { this.payload = payload; }
}
