package com.example.kafka.model;

import java.util.UUID;

public class Order {

    private String orderId;
    private String customerId;
    private String product;
    private int quantity;
    private double totalAmount;

    public Order() {}

    public Order(String customerId, String product, int quantity, double totalAmount) {
        this.orderId = UUID.randomUUID().toString();
        this.customerId = customerId;
        this.product = product;
        this.quantity = quantity;
        this.totalAmount = totalAmount;
    }

    public String getOrderId()      { return orderId; }
    public String getCustomerId()   { return customerId; }
    public String getProduct()      { return product; }
    public int getQuantity()        { return quantity; }
    public double getTotalAmount()  { return totalAmount; }

    public void setOrderId(String orderId)          { this.orderId = orderId; }
    public void setCustomerId(String customerId)    { this.customerId = customerId; }
    public void setProduct(String product)          { this.product = product; }
    public void setQuantity(int quantity)           { this.quantity = quantity; }
    public void setTotalAmount(double totalAmount)  { this.totalAmount = totalAmount; }

    @Override
    public String toString() {
        return String.format("Order{id='%s', customer='%s', product='%s', qty=%d, total=%.2f}",
                orderId, customerId, product, quantity, totalAmount);
    }
}
