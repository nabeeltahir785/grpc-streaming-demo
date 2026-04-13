package com.example.grpc.flink;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.example.grpc.pipeline.SensorEventDto;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import java.net.InetSocketAddress;

/**
 * Flink Sink that writes enriched SensorEventDto records to Cassandra.
 */
public class CassandraSinkFunction extends RichSinkFunction<SensorEventDto> {

    private static final long serialVersionUID = 1L;

    private final String cassandraHost;
    private final int cassandraPort;

    private transient CqlSession session;
    private transient PreparedStatement insertStmt;

    public CassandraSinkFunction(String cassandraHost, int cassandraPort) {
        this.cassandraHost = cassandraHost;
        this.cassandraPort = cassandraPort;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        session = CqlSession.builder()
                .addContactPoint(new InetSocketAddress(cassandraHost, cassandraPort))
                .withLocalDatacenter("datacenter1")
                .withKeyspace("pipeline")
                .build();

        insertStmt = session.prepare(
                "INSERT INTO sensor_events " +
                "(event_id, source, sensor_id, temperature, humidity, event_ts, processed, process_ts, anomaly) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
        );

        System.out.println("  ✓ Cassandra sink opened (host: " + cassandraHost + ":" + cassandraPort + ")");
    }

    @Override
    public void invoke(SensorEventDto event, Context context) throws Exception {
        session.execute(insertStmt.bind(
                event.getEventId(),
                event.getSource(),
                event.getSensorId(),
                event.getTemperature(),
                event.getHumidity(),
                event.getTimestamp(),
                event.isProcessed(),
                event.getProcessTimestamp(),
                event.isAnomaly()
        ));
    }

    @Override
    public void close() throws Exception {
        if (session != null) {
            session.close();
            System.out.println("  ✓ Cassandra sink closed.");
        }
        super.close();
    }
}
