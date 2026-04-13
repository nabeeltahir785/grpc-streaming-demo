package com.example.grpc.flink;

import com.example.grpc.pipeline.EventSerializer;
import com.example.grpc.pipeline.SensorEventDto;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;

/**
 * Flink DeserializationSchema for consuming SensorEventDto from Kafka as JSON strings.
 */
public class EventDeserializationSchema implements DeserializationSchema<SensorEventDto> {

    private static final long serialVersionUID = 1L;

    @Override
    public SensorEventDto deserialize(byte[] message) throws IOException {
        try {
            return EventSerializer.fromBytes(message);
        } catch (Exception e) {
            // Log and skip malformed records
            System.err.println("  ⚠ Failed to deserialize event: " + e.getMessage());
            return null;
        }
    }

    @Override
    public boolean isEndOfStream(SensorEventDto nextElement) {
        return false;
    }

    @Override
    public TypeInformation<SensorEventDto> getProducedType() {
        return TypeInformation.of(SensorEventDto.class);
    }
}
