package com.my_connector.source;

import org.postgresql.PGConnection;
import org.postgresql.replication.PGReplicationStream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.util.Properties;

public class WalReader {
    private static final Logger log = LoggerFactory.getLogger(WalReader.class);
    private static final String SLOT_NAME = "my_connector_slot";

    private final String jdbcUrl;
    private final String user;
    private final String password;

    public WalReader(String jdbcUrl, String user, String password) {
        this.jdbcUrl = jdbcUrl;
        this.user = user;
        this.password = password;
    }

    public void stream(WalEventHandler handler) throws Exception {
        Properties props = new Properties();
        props.setProperty("user", user);
        props.setProperty("password", password);
        props.setProperty("replication", "database");
        props.setProperty("assumeMinServerVersion", "10.0");
        props.setProperty("preferQueryMode", "simple");

        boolean slotExists;
        try (Connection sqlConn = DriverManager.getConnection(jdbcUrl, user, password)) {
            sqlConn.createStatement().execute(
                "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots " +
                "WHERE slot_name = '" + SLOT_NAME + "' AND active_pid IS NOT NULL"
            );
            try (ResultSet rs = sqlConn.createStatement().executeQuery(
                    "SELECT 1 FROM pg_replication_slots WHERE slot_name = '" + SLOT_NAME + "'")) {
                slotExists = rs.next();
            }
        }

        if (!slotExists) {
            try (Connection slotConn = DriverManager.getConnection(jdbcUrl, props)) {
                slotConn.unwrap(PGConnection.class)
                    .getReplicationAPI()
                    .createReplicationSlot()
                    .logical()
                    .withSlotName(SLOT_NAME)
                    .withOutputPlugin("test_decoding")
                    .make();
                log.info("Replication slot created: {}", SLOT_NAME);
            }
        } else {
            log.info("Replication slot already exists, reusing");
        }

        Connection conn = DriverManager.getConnection(jdbcUrl, props);
        PGConnection pgConn = conn.unwrap(PGConnection.class);

        PGReplicationStream stream = pgConn.getReplicationAPI()
            .replicationStream()
            .logical()
            .withSlotName(SLOT_NAME)
            .withSlotOption("include-xids", false)
            .withSlotOption("skip-empty-xacts", true)
            .start();
        
        log.info("WAL streaming started");

        while (true) {
            ByteBuffer msg = stream.readPending();
            if (msg == null) {
                Thread.sleep(100);
                continue;
            }

            int offset = msg.arrayOffset();
            byte[] source = msg.array();
            String message = new String(source, offset, source.length - offset);

            WalEvent event = new WalMessageParser().parse(message);
            if (event != null) {
                log.info("WAL event: {}", event);
                handler.handle(event);
            }

            stream.setAppliedLSN(stream.getLastReceiveLSN());
            stream.setFlushedLSN(stream.getLastReceiveLSN());
        }
    }

    @FunctionalInterface
    public interface WalEventHandler {
        void handle(WalEvent event) throws Exception;
    }
}
