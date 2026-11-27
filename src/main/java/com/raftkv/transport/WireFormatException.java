package com.raftkv.transport;

/** A message from the network could not be decoded. The sender is not trusted, so this is expected input. */
public final class WireFormatException extends Exception {

    public WireFormatException(String message) {
        super(message);
    }

    public WireFormatException(String message, Throwable cause) {
        super(message, cause);
    }
}
