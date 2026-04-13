package com.example.grpc.client;

import java.util.List;

/**
 * Prints a rich ASCII comparison table for gRPC vs REST benchmark results.
 */
public class TablePrinter {

    private static final String ANSI_RESET  = "\u001B[0m";
    private static final String ANSI_BOLD   = "\u001B[1m";
    private static final String ANSI_GREEN  = "\u001B[32m";
    private static final String ANSI_CYAN   = "\u001B[36m";
    private static final String ANSI_YELLOW = "\u001B[33m";

    // Column widths (visible characters, excluding ANSI codes)
    private static final int COL1 = 19;  // Pattern
    private static final int COL2 = 27;  // gRPC
    private static final int COL3 = 27;  // REST
    private static final int COL4 = 18;  // Advantage
    private static final int TOTAL_WIDTH = COL1 + COL2 + COL3 + COL4 + 5; // +5 for borders

    /**
     * Prints the full comparison table.
     */
    public static void printComparisonTable(List<BenchmarkResult> grpcResults,
                                            List<BenchmarkResult> restResults) {

        String[] patterns = {"Unary", "Server Stream", "Client Stream", "Bidi Stream"};

        System.out.println();
        printSolidLine('╔', '╦', '╗');
        printTitle("gRPC vs REST Performance Benchmark Results");
        printSolidLine('╠', '╬', '╣');

        // Header row
        System.out.printf("║ %-" + COL1 + "s", "Pattern");
        System.out.printf("║ %-" + COL2 + "s", " gRPC (Protobuf)");
        System.out.printf("║ %-" + COL3 + "s", " REST (JSON)");
        System.out.printf("║ %-" + COL4 + "s║%n", " gRPC Advantage");
        printSolidLine('╠', '╬', '╣');

        for (int i = 0; i < patterns.length; i++) {
            BenchmarkResult grpc = grpcResults.get(i);
            BenchmarkResult rest = restResults.get(i);

            double latencyAdv = rest.getAvgLatencyMs() / Math.max(grpc.getAvgLatencyMs(), 0.001);
            double serdeAdv = (rest.getAvgSerdeUs() + rest.getAvgDeserdeUs())
                    / Math.max(grpc.getAvgSerdeUs() + grpc.getAvgDeserdeUs(), 0.001);
            double payloadAdv = (double) rest.getPayloadBytes() / Math.max(grpc.getPayloadBytes(), 1);

            // Row 1: Pattern name + Latency
            printRow(patterns[i],
                    String.format("Latency: %8.2f ms", grpc.getAvgLatencyMs()),
                    String.format("Latency: %8.2f ms", rest.getAvgLatencyMs()),
                    formatAdvantage(latencyAdv, "faster"));

            // Row 2: Serde
            printRow("",
                    String.format("Serde:   %8.2f µs", grpc.getAvgSerdeUs() + grpc.getAvgDeserdeUs()),
                    String.format("Serde:   %8.2f µs", rest.getAvgSerdeUs() + rest.getAvgDeserdeUs()),
                    formatAdvantage(serdeAdv, "faster"));

            // Row 3: Payload
            printRow("",
                    String.format("Payload: %6d bytes", grpc.getPayloadBytes()),
                    String.format("Payload: %6d bytes", rest.getPayloadBytes()),
                    formatAdvantage(payloadAdv, "smaller"));

            // Row 4: P99
            printRow("",
                    String.format("P99:     %8.2f ms", grpc.getP99LatencyMs()),
                    String.format("P99:     %8.2f ms", rest.getP99LatencyMs()),
                    "");

            if (i < patterns.length - 1) {
                printDashLine();
            }
        }

        printSolidLine('╚', '╩', '╝');

        // Summary
        printSummary(grpcResults, restResults);
    }

    // ─── Row Printing ───────────────────────────────

    private static void printRow(String col1, String col2, String col3, String col4) {
        System.out.printf("║ %-" + COL1 + "s║ %-" + COL2 + "s║ %-" + COL3 + "s║ %-" + COL4 + "s║%n",
                col1, col2, col3, col4);
    }

    private static String formatAdvantage(double factor, String label) {
        if (factor >= 1.0) {
            return String.format(ANSI_GREEN + "%5.1fx %s" + ANSI_RESET, factor, label);
        } else {
            return String.format("%5.1fx %s", factor, label);
        }
    }

    // ─── Summary ────────────────────────────────────

    private static void printSummary(List<BenchmarkResult> grpcResults,
                                     List<BenchmarkResult> restResults) {
        double totalGrpcLatency = grpcResults.stream().mapToDouble(BenchmarkResult::getAvgLatencyMs).sum();
        double totalRestLatency = restResults.stream().mapToDouble(BenchmarkResult::getAvgLatencyMs).sum();
        long totalGrpcBytes = grpcResults.stream().mapToLong(BenchmarkResult::getPayloadBytes).sum();
        long totalRestBytes = restResults.stream().mapToLong(BenchmarkResult::getPayloadBytes).sum();
        double totalGrpcSerde = grpcResults.stream()
                .mapToDouble(r -> r.getAvgSerdeUs() + r.getAvgDeserdeUs()).sum();
        double totalRestSerde = restResults.stream()
                .mapToDouble(r -> r.getAvgSerdeUs() + r.getAvgDeserdeUs()).sum();

        System.out.println();
        System.out.println(ANSI_BOLD + "  ══════════════════════════════════════════════" + ANSI_RESET);
        System.out.println(ANSI_BOLD + "                    SUMMARY" + ANSI_RESET);
        System.out.println(ANSI_BOLD + "  ══════════════════════════════════════════════" + ANSI_RESET);
        System.out.println();

        System.out.printf("  %-25s %s%n", "Serialization (Protobuf vs JSON):",
                formatSummaryLine(totalRestSerde / Math.max(totalGrpcSerde, 0.001), "faster serde"));
        System.out.printf("  %-25s %s%n", "Payload size:",
                formatSummaryLine((double) totalRestBytes / Math.max(totalGrpcBytes, 1), "smaller payload"));
        System.out.printf("  %-25s %s%n", "Round-trip latency:",
                formatSummaryLine(totalRestLatency / Math.max(totalGrpcLatency, 0.001), "faster latency"));

        System.out.println();
        System.out.printf("  %-25s gRPC: %,d bytes  |  REST: %,d bytes%n",
                "Total payload:", totalGrpcBytes, totalRestBytes);
        System.out.printf("  %-25s gRPC: %.2f ms  |  REST: %.2f ms%n",
                "Total avg latency:", totalGrpcLatency, totalRestLatency);
        System.out.printf("  %-25s gRPC: %.2f µs  |  REST: %.2f µs%n",
                "Total avg serde:", totalGrpcSerde, totalRestSerde);
        System.out.println();
        System.out.println("  Iterations per pattern: " + grpcResults.get(0).getIterations());
        System.out.println("  Stream chunks: 50 × 1KB per pattern");
        System.out.println();
    }

    private static String formatSummaryLine(double factor, String label) {
        if (factor >= 1.0) {
            return ANSI_GREEN + ANSI_BOLD + String.format("%.1fx %s", factor, label) + ANSI_RESET;
        }
        return String.format("%.1fx %s", factor, label);
    }

    // ─── Line Drawing ───────────────────────────────

    private static void printSolidLine(char left, char mid, char right) {
        StringBuilder sb = new StringBuilder();
        sb.append(left).append("═".repeat(COL1 + 1));
        sb.append(mid).append("═".repeat(COL2 + 1));
        sb.append(mid).append("═".repeat(COL3 + 1));
        sb.append(mid).append("═".repeat(COL4 + 1));
        sb.append(right);
        System.out.println(sb);
    }

    private static void printDashLine() {
        StringBuilder sb = new StringBuilder();
        sb.append("╠").append("─".repeat(COL1 + 1));
        sb.append("╬").append("─".repeat(COL2 + 1));
        sb.append("╬").append("─".repeat(COL3 + 1));
        sb.append("╬").append("─".repeat(COL4 + 1));
        sb.append("╣");
        System.out.println(sb);
    }

    private static void printTitle(String text) {
        int innerWidth = COL1 + COL2 + COL3 + COL4 + 4; // +4 for inner borders
        int pad = (innerWidth - text.length()) / 2;
        System.out.printf("║%" + (pad + text.length()) + "s%" + (innerWidth - pad - text.length() + 1) + "s%n",
                ANSI_BOLD + ANSI_CYAN + text + ANSI_RESET, "║");
    }
}
