package com.my_connector.sink;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class FileSinkWorker {
    private final KafkaConsumer<String, String> consumer;
    private final String outputFilePath;
    private final Logger log = LoggerFactory.getLogger(FileSinkWorker.class);

    public FileSinkWorker(String bootstrapServers, String topic, String outputFilePath) {
        this.outputFilePath = outputFilePath;
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("group.id", "file-sink-group");
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "false");
        this.consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));
    }

    public void run() throws Exception {
        new java.io.File("output").mkdirs();
        try (PrintWriter writer = new PrintWriter(new FileWriter(outputFilePath, true))) {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMinutes(500));
                for (ConsumerRecord<String, String> record : records) {
                    log.info("Sink: " + record.value());
                    writer.println(record.value());
                    writer.flush();
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        }
    }
}
