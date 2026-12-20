package com.streamforge.storage.log;

public class CorruptLogException extends RuntimeException {

    public CorruptLogException(String message) {
        super(message);
    }
}
