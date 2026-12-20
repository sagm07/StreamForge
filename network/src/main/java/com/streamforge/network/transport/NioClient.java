package com.streamforge.network.transport;

import com.streamforge.network.codec.FrameCodec;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;

public final class NioClient implements Closeable {

    private final SocketChannel channel;

    private NioClient(SocketChannel channel) {
        this.channel = channel;
    }

    private static final int CONNECT_TIMEOUT_MS = 500;

    public static NioClient connect(String host, int port) {
        SocketChannel ch = null;
        try {
            ch = SocketChannel.open();
            ch.configureBlocking(false);
            ch.connect(new InetSocketAddress(host, port));
            long deadline = System.currentTimeMillis() + CONNECT_TIMEOUT_MS;
            while (!ch.finishConnect()) {
                if (System.currentTimeMillis() >= deadline) {
                    ch.close();
                    throw new IOException("Connect timed out");
                }
                Thread.sleep(1);
            }
            ch.configureBlocking(true);
            return new NioClient(ch);
        } catch (IOException e) {
            if (ch != null) try { ch.close(); } catch (IOException ignored) {}
            throw new UncheckedIOException("Failed to connect to " + host + ":" + port, e);
        } catch (InterruptedException e) {
            if (ch != null) try { ch.close(); } catch (IOException ignored) {}
            Thread.currentThread().interrupt();
            throw new UncheckedIOException("Failed to connect to " + host + ":" + port,
                    new IOException("Interrupted during connect"));
        }
    }

    public ByteBuffer sendAndReceive(ByteBuffer requestPayload) {
        ByteBuffer frame = FrameCodec.encode(requestPayload);
        writeFully(frame);
        return readResponse();
    }

    @Override
    public void close() {
        try {
            channel.close();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to close client", e);
        }
    }

    public boolean isOpen() {
        return channel.isOpen() && channel.isConnected();
    }

    private void writeFully(ByteBuffer buf) {
        try {
            while (buf.hasRemaining()) {
                channel.write(buf);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to send request", e);
        }
    }

    private ByteBuffer readResponse() {
        try {
            ByteBuffer lengthBuf = ByteBuffer.allocate(FrameCodec.LENGTH_FIELD_BYTES);
            readFully(lengthBuf);
            lengthBuf.flip();
            int payloadLength = lengthBuf.getInt();

            if (payloadLength <= 0 || payloadLength > FrameCodec.MAX_FRAME_BYTES) {
                throw new IOException("Invalid response frame length: " + payloadLength);
            }

            ByteBuffer payload = ByteBuffer.allocate(payloadLength);
            readFully(payload);
            payload.flip();
            return payload;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read response", e);
        }
    }

    private void readFully(ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            int read = channel.read(buf);
            if (read == -1) {
                throw new IOException("Connection closed by server");
            }
        }
    }
}
