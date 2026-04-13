package com.example.grpc.pipeline;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Jackson-based serializer/deserializer for SensorEventDto ↔ JSON.
 */
public class EventSerializer {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private EventSerializer() {}

    /**
     * Serialize SensorEventDto to JSON string.
     */
    public static String toJson(SensorEventDto event) {
        try {
            return MAPPER.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize SensorEventDto", e);
        }
    }

    /**
     * Deserialize JSON string to SensorEventDto.
     */
    public static SensorEventDto fromJson(String json) {
        try {
            return MAPPER.readValue(json, SensorEventDto.class);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to deserialize SensorEventDto: " + json, e);
        }
    }

    /**
     * Deserialize byte array to SensorEventDto.
     */
    public static SensorEventDto fromBytes(byte[] bytes) {
        try {
            return MAPPER.readValue(bytes, SensorEventDto.class);
        } catch (Exception e) {
            throw new RuntimeException("Failed to deserialize SensorEventDto from bytes", e);
        }
    }

    /**
     * Returns the shared ObjectMapper instance.
     */
    public static ObjectMapper mapper() {
        return MAPPER;
    }
}
