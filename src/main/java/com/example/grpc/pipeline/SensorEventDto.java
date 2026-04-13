package com.example.grpc.pipeline;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;

/**
 * Shared POJO for sensor events flowing through the pipeline.
 * Used for Kafka serialization, Flink processing, and REST DTOs.
 */
public class SensorEventDto implements Serializable {

    private static final long serialVersionUID = 1L;

    @JsonProperty("event_id")
    private String eventId;

    @JsonProperty("source")
    private String source;          // "grpc" or "rest"

    @JsonProperty("sensor_id")
    private String sensorId;

    @JsonProperty("temperature")
    private double temperature;

    @JsonProperty("humidity")
    private double humidity;

    @JsonProperty("timestamp")
    private long timestamp;

    // ── Set by Flink during processing ──
    @JsonProperty("processed")
    private boolean processed;

    @JsonProperty("process_timestamp")
    private long processTimestamp;

    @JsonProperty("anomaly")
    private boolean anomaly;

    public SensorEventDto() {}

    public SensorEventDto(String eventId, String source, String sensorId,
                          double temperature, double humidity, long timestamp) {
        this.eventId = eventId;
        this.source = source;
        this.sensorId = sensorId;
        this.temperature = temperature;
        this.humidity = humidity;
        this.timestamp = timestamp;
        this.processed = false;
        this.processTimestamp = 0;
        this.anomaly = false;
    }

    // ─── Getters / Setters ──────────────────────────

    public String getEventId() { return eventId; }
    public void setEventId(String eventId) { this.eventId = eventId; }

    public String getSource() { return source; }
    public void setSource(String source) { this.source = source; }

    public String getSensorId() { return sensorId; }
    public void setSensorId(String sensorId) { this.sensorId = sensorId; }

    public double getTemperature() { return temperature; }
    public void setTemperature(double temperature) { this.temperature = temperature; }

    public double getHumidity() { return humidity; }
    public void setHumidity(double humidity) { this.humidity = humidity; }

    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }

    public boolean isProcessed() { return processed; }
    public void setProcessed(boolean processed) { this.processed = processed; }

    public long getProcessTimestamp() { return processTimestamp; }
    public void setProcessTimestamp(long processTimestamp) { this.processTimestamp = processTimestamp; }

    public boolean isAnomaly() { return anomaly; }
    public void setAnomaly(boolean anomaly) { this.anomaly = anomaly; }

    @Override
    public String toString() {
        return "SensorEvent{" +
                "id='" + eventId + '\'' +
                ", source='" + source + '\'' +
                ", sensor='" + sensorId + '\'' +
                ", temp=" + temperature +
                ", humidity=" + humidity +
                ", anomaly=" + anomaly +
                '}';
    }
}
