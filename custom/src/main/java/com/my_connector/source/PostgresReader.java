package com.my_connector.source;

import java.sql.SQLException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.my_connector.model.UserEvent;

public class PostgresReader {
    private final String jdbcUrl;
    private final String user;
    private final String password;
    private final Connection conn;
    private final Logger log = LoggerFactory.getLogger(PostgresReader.class);

    public PostgresReader(String jdbcUrl, String user, String password) throws SQLException{
        this.jdbcUrl = jdbcUrl;
        this.user = user;
        this.password = password;
        this.conn = DriverManager.getConnection(jdbcUrl, user, password);
    }

    public List<UserEvent> readAll() throws SQLException {
        List<UserEvent> result = new ArrayList<>();
        try (PreparedStatement stmt = conn.prepareStatement("select * from users");
             ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                UserEvent event = new UserEvent(
                    rs.getString("user_id"),
                    rs.getString("name"),
                    rs.getString("email")
                );
                result.add(event);
            }
        }

        return result;
    }

    public List<UserEvent> readSince(int lastId) throws SQLException {
        List<UserEvent> result = new ArrayList<>();
        try (PreparedStatement stmt = conn.prepareStatement("select * from users where user_id > ? order by user_id asc")) {
            
            stmt.setInt(1, lastId);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    result.add(new UserEvent(rs.getString("user_id"), rs.getString("name"), rs.getString("email")));
                }
            }
        } 

        return result;
    }

    public void close() throws SQLException {
        log.info("Closing postgres connection");
        conn.close();
    }
}
