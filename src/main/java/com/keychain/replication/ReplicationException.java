package com.keychain.replication;

/**
 * Exception thrown during replication operations.
 */
public class ReplicationException extends Exception {
    public ReplicationException(String message) {
        super(message);
    }

    public ReplicationException(String message, Throwable cause) {
        super(message, cause);
    }
}
