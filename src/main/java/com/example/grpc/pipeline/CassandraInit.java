package com.example.grpc.pipeline;

import com.datastax.oss.driver.api.core.CqlSession;

import java.net.InetSocketAddress;

/**
 * Initializes the Cassandra keyspace and table for the pipeline.
 * Run once before starting the Flink job.
 */
public class CassandraInit {

    private static final String CASSANDRA_HOST = System.getProperty("cassandra.host", "localhost");
    private static final int CASSANDRA_PORT = Integer.parseInt(System.getProperty("cassandra.port", "9042"));

    public static void main(String[] args) {
        System.out.println("═══════════════════════════════════════");
        System.out.println("  Cassandra Schema Initializer");
        System.out.println("  Host: " + CASSANDRA_HOST + ":" + CASSANDRA_PORT);
        System.out.println("═══════════════════════════════════════");

        try (CqlSession session = CqlSession.builder()
                .addContactPoint(new InetSocketAddress(CASSANDRA_HOST, CASSANDRA_PORT))
                .withLocalDatacenter("datacenter1")
                .build()) {

            // Create keyspace
            session.execute(
                    "CREATE KEYSPACE IF NOT EXISTS pipeline " +
                    "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"
            );
            System.out.println("  ✓ Keyspace 'pipeline' created.");

            // Create table
            session.execute(
                    "CREATE TABLE IF NOT EXISTS pipeline.sensor_events (" +
                    "  event_id    TEXT PRIMARY KEY," +
                    "  source      TEXT," +
                    "  sensor_id   TEXT," +
                    "  temperature DOUBLE," +
                    "  humidity    DOUBLE," +
                    "  event_ts    BIGINT," +
                    "  processed   BOOLEAN," +
                    "  process_ts  BIGINT," +
                    "  anomaly     BOOLEAN" +
                    ")"
            );
            System.out.println("  ✓ Table 'pipeline.sensor_events' created.");

            // Create index on source for querying by pipeline path
            session.execute(
                    "CREATE INDEX IF NOT EXISTS idx_source ON pipeline.sensor_events (source)"
            );
            System.out.println("  ✓ Index on 'source' created.");

            System.out.println();
            System.out.println("  ✓ Cassandra schema initialization complete.");

        } catch (Exception e) {
            System.err.println("  ✗ Cassandra init failed: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }
}
