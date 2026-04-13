package com.example.grpc.client;

/**
 * Holds benchmark metrics for a single test pattern (gRPC or REST).
 */
public class BenchmarkResult {

    private final String protocol;
    private final String pattern;
    private double avgLatencyMs;
    private double minLatencyMs;
    private double maxLatencyMs;
    private double p99LatencyMs;
    private double avgSerdeUs;     // microseconds
    private double avgDeserdeUs;   // microseconds
    private long payloadBytes;
    private int iterations;

    public BenchmarkResult(String protocol, String pattern) {
        this.protocol = protocol;
        this.pattern = pattern;
    }

    // ─── Setters (builder-style) ────────────────────

    public BenchmarkResult avgLatencyMs(double v)  { this.avgLatencyMs = v; return this; }
    public BenchmarkResult minLatencyMs(double v)  { this.minLatencyMs = v; return this; }
    public BenchmarkResult maxLatencyMs(double v)  { this.maxLatencyMs = v; return this; }
    public BenchmarkResult p99LatencyMs(double v)  { this.p99LatencyMs = v; return this; }
    public BenchmarkResult avgSerdeUs(double v)    { this.avgSerdeUs = v; return this; }
    public BenchmarkResult avgDeserdeUs(double v)  { this.avgDeserdeUs = v; return this; }
    public BenchmarkResult payloadBytes(long v)    { this.payloadBytes = v; return this; }
    public BenchmarkResult iterations(int v)       { this.iterations = v; return this; }

    // ─── Getters ────────────────────────────────────

    public String getProtocol()      { return protocol; }
    public String getPattern()       { return pattern; }
    public double getAvgLatencyMs()  { return avgLatencyMs; }
    public double getMinLatencyMs()  { return minLatencyMs; }
    public double getMaxLatencyMs()  { return maxLatencyMs; }
    public double getP99LatencyMs()  { return p99LatencyMs; }
    public double getAvgSerdeUs()    { return avgSerdeUs; }
    public double getAvgDeserdeUs()  { return avgDeserdeUs; }
    public long getPayloadBytes()    { return payloadBytes; }
    public int getIterations()       { return iterations; }
}
