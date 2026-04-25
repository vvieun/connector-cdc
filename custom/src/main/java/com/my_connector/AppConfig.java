package com.my_connector;

import java.io.InputStream;
import java.util.Properties;
import java.util.HashSet;
import java.util.Set;
import java.util.Arrays;

public class AppConfig {
    private final Properties props = new Properties();

    public AppConfig() throws Exception {
        InputStream input = getClass().getClassLoader().getResourceAsStream("config.properties");
        props.load(input);
    }

    public String getJdbcUrl() {
        return props.getProperty("db.url");
    }

    public String getJdbcUser() {
        return props.getProperty("db.user");
    }

    public String getJdbcPassword() {
        return props.getProperty("db.password");
    }

    public String getKafkaBootstrapServers() {
        return props.getProperty("kafka.bootstrap.servers");
    }

    public String getKafkaTopic() {
        return props.getProperty("kafka.topic");
    }

    public int getPollingInterval() {
        return Integer.parseInt(props.getProperty("polling.interval.seconds"));
    }

    public String getSourceMode() {
        return props.getProperty("source.mode");
    }

    public Set<String> getSourceTables() {
        String value = props.getProperty("source.tables", "");
        return new HashSet<>(Arrays.asList(value.split(",")));
    }

    public String getSchemaRegistryUrl() {
        return props.getProperty("schema.registry.url");
    }
}
