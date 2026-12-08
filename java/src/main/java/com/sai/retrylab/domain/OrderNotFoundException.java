package com.sai.retrylab.domain;

/** Thrown when an operation references an order id that does not exist — maps to HTTP 404. */
public class OrderNotFoundException extends RuntimeException {
    public OrderNotFoundException(String message) {
        super(message);
    }
}
