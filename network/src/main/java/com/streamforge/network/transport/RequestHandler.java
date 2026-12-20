package com.streamforge.network.transport;

import java.nio.ByteBuffer;

@FunctionalInterface
public interface RequestHandler {

    ByteBuffer handle(ByteBuffer request);
}
