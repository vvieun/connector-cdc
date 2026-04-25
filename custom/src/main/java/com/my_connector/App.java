package com.my_connector;

import com.my_connector.model.UserEvent;
import com.my_connector.producer.AvroEventProducer;
import com.my_connector.producer.KafkaEventProducer;
import com.my_connector.sink.FileSinkWorker;
import com.my_connector.source.PostgresReader;
import com.my_connector.source.WalReader;
import com.my_connector.OffsetStore;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class App {
    private static final Logger log = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) throws Exception {
        AppConfig config = new AppConfig();
        KafkaEventProducer producer = new KafkaEventProducer(config.getKafkaBootstrapServers(), config.getKafkaTopic());

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down");
            producer.close();
        }));

        FileSinkWorker sink = new FileSinkWorker(
                config.getKafkaBootstrapServers(),
                config.getKafkaTopic(),
                "output/users.json");

        new Thread(() -> {
            try {
                sink.run();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }).start();

        AtomicInteger insertCount = new AtomicInteger();
        AtomicInteger updateCount = new AtomicInteger();
        AtomicInteger deleteCount = new AtomicInteger();

        new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(60_000);
                } catch (InterruptedException e) {
                    break;
                }
                log.info("[metrics] INSERT={} UPDATE={} DELETE={}",
                        insertCount.getAndSet(0),
                        updateCount.getAndSet(0),
                        deleteCount.getAndSet(0));
            }
        }).start();

        if ("wal".equals(config.getSourceMode())) {
            WalReader walReader = new WalReader(config.getJdbcUrl(), config.getJdbcUser(), config.getJdbcPassword());
            AvroEventProducer avroProducer = new AvroEventProducer(
                config.getKafkaBootstrapServers(),
                config.getSchemaRegistryUrl(),
                config.getKafkaTopic()
            );
            new Thread(() -> {
                try {
                    walReader.stream(event -> {
                        if (!config.getSourceTables().contains(event.getTable())) {
                            return;
                        }
                        switch (event.getOperation()) {
                            case "INSERT" -> insertCount.incrementAndGet();
                            case "UPDATE" -> updateCount.incrementAndGet();
                            case "DELETE" -> deleteCount.incrementAndGet();
                        }
                        avroProducer.send(event);
                    });
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }).start();
        } else

        {
            PostgresReader reader = new PostgresReader(config.getJdbcUrl(), config.getJdbcUser(),
                    config.getJdbcPassword());
            OffsetStore offsetStore = new OffsetStore("offset.dat");
            while (true) {
                int lastId = offsetStore.load();
                log.info("Starting from lastId: {}", lastId);
                List<UserEvent> users = reader.readSince(lastId);
                for (UserEvent user : users) {
                    log.info("Sending event: {}", user);
                    producer.send(user.getUserId(), user.toString());
                    lastId = Integer.parseInt(user.getUserId());
                    offsetStore.save(lastId);
                }
                Thread.sleep(config.getPollingInterval() * 1000L);
            }
        }

    }
}
