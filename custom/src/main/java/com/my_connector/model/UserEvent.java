package com.my_connector.model;

import com.fasterxml.jackson.databind.ObjectMapper;

public class UserEvent {
    private final String userId;
    private final String name;
    private final String email;

    public UserEvent(String userId, String name, String email) {
        this.userId = userId;
        this.name = name;
        this.email = email;
    }

    public String getUserId() {
        return userId;
    }

    public String getName() {
        return name;
    }

    public String getEmail() {
        return email;
    }

    @Override
    public String toString() {
        try {
            return new ObjectMapper().writeValueAsString(this);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}