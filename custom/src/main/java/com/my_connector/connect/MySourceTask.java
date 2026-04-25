package com.my_connector.connect;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.my_connector.source.WalEvent;
import com.my_connector.source.WalReader;

import org.apache.kafka.connect.source.SourceTask;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;

public class MySourceTask extends SourceTask {
    private static final Logger log = LoggerFactory.getLogger(MySourceTask.class);

    private WalReader walReader;
    private final LinkedBlockingQueue<WalEvent> queue = new LinkedBlockingQueue<>();
    private String topic;
    private Schema avroSchema;

    @Override
    public void start(Map<String, String> props) {
        topic = props.get("kafka.topic");

        try {
            InputStream schemaStream = getClass().getClassLoader().getResourceAsStream("wal_event.avsc");
            avroSchema = new Schema.Parser().parse(schemaStream);

            walReader = new WalReader(
                    props.get("db.url"),
                    props.get("db.user"),
                    props.get("db.password"));

            new Thread(() -> {
                try {
                    walReader.stream(queue::add);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }).start();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        List<SourceRecord> records = new ArrayList<>();
        WalEvent event = queue.poll(100, java.util.concurrent.TimeUnit.MILLISECONDS);
        if (event != null) {
            GenericRecord avroRecord = new GenericData.Record(avroSchema);
            avroRecord.put("op", event.getOperation());
            avroRecord.put("table", event.getTable());
            avroRecord.put("data", event.getData());

            records.add(new SourceRecord(
                    Map.of("slot", "my_connector_slot"),
                    Map.of("lsn", "0"),
                    topic,
                    null,
                    event.getTable(),
                    null,
                    avroRecord));
        }

        return records;
    }

    @Override
    public void stop() {
        log.info("MySourceTask stopping");
    }

    @Override
    public String version() {
        return "1.0";
    }
}
