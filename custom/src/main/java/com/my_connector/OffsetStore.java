package com.my_connector;

import java.io.*;
import java.nio.file.*;

public class OffsetStore {
    private final String filePath;

    public OffsetStore(String filePath) {
        this.filePath = filePath;
    }

    public int load() {
        try {
            String content = Files.readString(Path.of(filePath)).trim();
            return Integer.parseInt(content);
        } catch (Exception e) {
            return 0;
        }
    }

    public void save(int lastId) {
        try {
            Files.writeString(Path.of(filePath), String.valueOf(lastId));
        } catch (IOException e) {
            throw new RuntimeException("Failed to save offset", e);
        }
    }
}
