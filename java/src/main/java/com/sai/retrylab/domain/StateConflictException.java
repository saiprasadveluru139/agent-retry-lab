package com.sai.retrylab.domain;

/** Thrown when a step is attempted against an order in the wrong state,
 * or with a stale expected version — maps to HTTP 409. */
public class StateConflictException extends RuntimeException {
    public StateConflictException(String message) {
        super(message);
    }
}
