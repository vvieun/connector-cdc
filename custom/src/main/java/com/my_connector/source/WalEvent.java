package com.my_connector.source;

import java.util.Map;

public class WalEvent {
    private final String operation;
    private final String table;
    private final Map<String, String> data;

    public WalEvent(String operation, String table, Map<String, String> data) {
        this.operation = operation;
        this.table = table;
        this.data = data;
    }

    public String getOperation() {
        return operation; 
    }

    public String getTable() {
        return table;
    }

    public Map<String, String> getData() {
        return data;
    }

    @Override
    public String toString() {
        return "WalEvent{op=" + operation + ", table=" + table + ", data=" + data + "}";
    }
}
