package com.my_connector.producer;

import java.io.InputStream;
import java.util.Properties;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;

import org.slf4j.LoggerFactory;

import com.my_connector.source.WalEvent;

import io.confluent.kafka.serializers.KafkaAvroSerializer;

public class AvroEventProducer {
    private static final Logger log = LoggerFactory.getLogger(AvroEventProducer.class);
    private final KafkaProducer<String, GenericRecord> producer;
    private final Schema schema;
    private final String topic;

    public AvroEventProducer(String bootstrapServers, String schemaRegistryUrl, String topic) throws Exception {
        this.topic = topic;
        InputStream schemaStream = getClass().getClassLoader().getResourceAsStream("wal_event.avsc");
        this.schema = new Schema.Parser().parse(schemaStream);

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", KafkaAvroSerializer.class.getName());
        props.put("schema.registry.url", schemaRegistryUrl);

        this.producer = new KafkaProducer<>(props);
    }

    public void send(WalEvent event) throws Exception {
        GenericRecord record = new GenericData.Record(schema);
        record.put("op", event.getOperation());
        record.put("table", event.getTable());
        record.put("data", event.getData());

        producer.send(new ProducerRecord<>(topic, event.getTable(), record)).get();
        log.info("Sent avro record: {}", event);
    }

    public void close() {
        producer.close();
    }
}
