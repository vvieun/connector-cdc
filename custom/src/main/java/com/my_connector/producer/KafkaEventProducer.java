package com.my_connector.producer;

import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KafkaEventProducer {
    private final KafkaProducer<String, String> producer;
    private final String topic;
    private static final Logger log = LoggerFactory.getLogger(KafkaEventProducer.class);

    public KafkaEventProducer(String bootstrapServers, String topic) {
        this.topic = topic;
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("request.timeout.ms", "3000");
        props.put("delivery.timeout.ms", "3000");
        props.put("max.block.ms", "3000");
        this.producer = new KafkaProducer<String, String>(props);
    }

    public void send(String key, String value) throws Exception {
        producer.send(new ProducerRecord<>(topic, key, value)).get();
    }

    public void sendWithRetry(String key, String value) throws Exception {
        int attempts = 3;
        long delayMs = 1000;
        for (int i = 0; i < attempts; i++) {
            try {
                send(key, value);
                return;
            } catch (Exception e) {
                if (i == attempts - 1) {
                    throw e;
                }
                log.info("Kafka send failed, retry {}/{} in {} ms", i + 1, attempts, delayMs);
                Thread.sleep(delayMs);
                delayMs *= 2;
            }
        }
    }

    public void sendToTopic(String topic, String key, String value) throws Exception {
        producer.send(new ProducerRecord<String, String>(topic, key, value)).get();
    }

    public void sendToTopicWithRetry(String topic, String key, String value) throws Exception {
        int attempts = 3;
        long delayMs = 1000;
        for (int i = 0; i < attempts; i++) {
            try {
                sendToTopic(topic, key, value);
                return;
            } catch (Exception e) {
                if (i == attempts - 1) {
                    throw e;
                }
                log.info("kafka send failed, retry {}/{} in {} ms", i + 1, attempts, delayMs);
                Thread.sleep(delayMs);
                delayMs *= 2;
            }
        }
    }

    public void close() {
        producer.close();
    }
}
