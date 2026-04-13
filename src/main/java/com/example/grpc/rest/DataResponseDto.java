package com.example.grpc.rest;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * JSON-serializable DTO mirroring Protobuf DataResponse.
 */
public class DataResponseDto {

    @JsonProperty("request_id")
    private String requestId;

    @JsonProperty("items_processed")
    private int itemsProcessed;

    @JsonProperty("payload")
    private String payload;

    public DataResponseDto() {}

    public DataResponseDto(String requestId, int itemsProcessed, String payload) {
        this.requestId = requestId;
        this.itemsProcessed = itemsProcessed;
        this.payload = payload;
    }

    public String getRequestId() { return requestId; }
    public void setRequestId(String requestId) { this.requestId = requestId; }

    public int getItemsProcessed() { return itemsProcessed; }
    public void setItemsProcessed(int itemsProcessed) { this.itemsProcessed = itemsProcessed; }

    public String getPayload() { return payload; }
    public void setPayload(String payload) { this.payload = payload; }
}
