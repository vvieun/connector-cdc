package com.my_connector;

import static org.junit.Assert.*;

import org.junit.Test;

import com.my_connector.source.WalEvent;
import com.my_connector.source.WalMessageParser;

public class AppTest {
    @Test
    public void shouldAnswerWithTrue() {
        assertTrue(true);
    }

    @Test
    public void testParseInsert() {
        WalMessageParser parser = new WalMessageParser();
        WalEvent event = parser.parse(
                "table public.users: INSERT: user_id[integer]:1 name[text]:'Bob'");
        assertEquals("INSERT", event.getOperation());
        assertEquals("public.users", event.getTable());
        assertEquals("Bob", event.getData().get("name"));
    }

    @Test
    public void testParseIgnoresBeginCommit() {
        assertNull(parser.parse("BEGIN 123"));
        assertNull(parser.parse("COMMIT 123"));
    }
}
