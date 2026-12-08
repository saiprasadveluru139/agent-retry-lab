package com.sai.retrylab.domain;

/** Order state machine for the synthetic experiment workflow. */
public enum OrderState {
    DRAFT, RESERVED, CHARGED, CONFIRMED, CANCELLED;

    /** Terminal states: no further step may run from them. */
    public boolean isTerminal() {
        return this == CONFIRMED || this == CANCELLED;
    }
}
