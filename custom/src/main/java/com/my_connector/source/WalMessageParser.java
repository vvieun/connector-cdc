package com.my_connector.source;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class WalMessageParser {
    private static final Pattern FIELD_PATTERN = Pattern.compile("(\\w+)\\[[^]]+]:'([^']*)'|(\\w+)\\[[^]]+]:(\\S+)");
    private static final Pattern HEADER_PATTERN = Pattern.compile("^table (\\S+):\\s+(INSERT|UPDATE|DELETE):\\s+(.*)$",
            Pattern.DOTALL);

    public WalEvent parse(String raw) {
        Matcher h = HEADER_PATTERN.matcher(raw.trim());

        if (!h.matches()) {
            return null;
        }

        String table = h.group(1);
        String operation = h.group(2);
        String fields = h.group(3);

        Map<String, String> data = new LinkedHashMap<>();
        Matcher f = FIELD_PATTERN.matcher(fields);
        while (f.find()) {
            if (f.group(1) != null) {
                data.put(f.group(1), f.group(2));
            } else {
                data.put(f.group(3), f.group(4));
            }
        }

        return new WalEvent(operation, table, data);
    }
}
