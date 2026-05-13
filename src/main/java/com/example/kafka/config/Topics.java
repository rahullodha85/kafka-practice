package com.example.kafka.config;

public enum Topics {
    ORDERS("orders"),
    PAYMENTS("payments"),
    SHIPMENTS("shipments");

    private final String name;

    Topics(String name) {
        this.name = name;
    }

    public String getName() {
        return name;
    }
}
