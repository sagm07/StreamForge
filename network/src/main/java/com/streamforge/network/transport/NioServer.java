package com.streamforge.network.transport;

import com.streamforge.network.codec.FrameCodec;
import com.streamforge.network.codec.MalformedFrameException;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Iterator;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

public final class NioServer implements Closeable {

    private static final int READ_BUF_SIZE = 64 * 1024;

    private final int port;
    private final RequestHandler handler;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final CountDownLatch startedLatch = new CountDownLatch(1);
    private final Queue<Runnable> pendingTasks = new ConcurrentLinkedQueue<>();

    private Selector selector;
    private ServerSocketChannel serverChannel;
    private Thread selectorThread;
    private volatile int boundPort;

    public NioServer(int port, RequestHandler handler) {
        this.port = port;
        this.handler = handler;
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            throw new IllegalStateException("Server already started");
        }
        try {
            selector = Selector.open();
            serverChannel = ServerSocketChannel.open();
            serverChannel.configureBlocking(false);
            serverChannel.bind(new InetSocketAddress("localhost", port));
            boundPort = serverChannel.socket().getLocalPort();
            serverChannel.register(selector, SelectionKey.OP_ACCEPT);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to start server on port " + port, e);
        }

        selectorThread = new Thread(this::selectorLoop, "nio-server-" + boundPort);
        selectorThread.setDaemon(true);
        selectorThread.start();
        startedLatch.countDown();
    }

    public void awaitStarted() throws InterruptedException {
        startedLatch.await();
    }

    public int port() {
        return boundPort;
    }

    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        selector.wakeup();
        try {
            if (selectorThread != null) {
                selectorThread.join(5000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        closeQuietly(serverChannel);
        closeQuietly(selector);
    }

    private void selectorLoop() {
        while (running.get()) {
            try {
                selector.select(1000);
            } catch (IOException e) {
                if (running.get()) {
                    throw new UncheckedIOException("Selector error", e);
                }
                return;
            }

            Runnable task;
            while ((task = pendingTasks.poll()) != null) {
                task.run();
            }

            Set<SelectionKey> keys = selector.selectedKeys();
            Iterator<SelectionKey> it = keys.iterator();
            while (it.hasNext()) {
                SelectionKey key = it.next();
                it.remove();

                if (!key.isValid()) continue;

                try {
                    if (key.isAcceptable()) {
                        handleAccept();
                    }
                    if (key.isValid() && key.isReadable()) {
                        handleRead(key);
                    }
                    if (key.isValid() && key.isWritable()) {
                        handleWrite(key);
                    }
                } catch (MalformedFrameException e) {
                    closeConnection(key);
                } catch (IOException e) {
                    closeConnection(key);
                }
            }
        }

        for (SelectionKey key : selector.keys()) {
            closeConnection(key);
        }
    }

    private void handleAccept() throws IOException {
        SocketChannel client = serverChannel.accept();
        if (client == null) return;

        client.configureBlocking(false);
        ConnectionBuffer connBuf = new ConnectionBuffer(READ_BUF_SIZE);
        client.register(selector, SelectionKey.OP_READ, connBuf);
    }

    private void handleRead(SelectionKey key) throws IOException {
        SocketChannel channel = (SocketChannel) key.channel();
        ConnectionBuffer connBuf = (ConnectionBuffer) key.attachment();

        connBuf.ensureCapacity(1);
        ByteBuffer readBuf = connBuf.readBuffer();

        int bytesRead = channel.read(readBuf);
        if (bytesRead == -1) {
            closeConnection(key);
            return;
        }

        connBuf.growToFrameIfNeeded();
        Queue<ByteBuffer> frames = connBuf.drainCompleteFrames();
        for (ByteBuffer requestPayload : frames) {
            ByteBuffer responsePayload = handler.handle(requestPayload);
            if (responsePayload != null) {
                ByteBuffer responseFrame = FrameCodec.encode(responsePayload);
                connBuf.enqueueWrite(responseFrame);
            }
        }

        if (connBuf.hasQueuedWrites()) {
            key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
        }
    }

    private void handleWrite(SelectionKey key) throws IOException {
        SocketChannel channel = (SocketChannel) key.channel();
        ConnectionBuffer connBuf = (ConnectionBuffer) key.attachment();
        Queue<ByteBuffer> writeQueue = connBuf.writeQueue();

        while (!writeQueue.isEmpty()) {
            ByteBuffer buf = writeQueue.peek();
            channel.write(buf);
            if (buf.hasRemaining()) {
                return;
            }
            writeQueue.poll();
        }

        key.interestOps(key.interestOps() & ~SelectionKey.OP_WRITE);
    }

    private void closeConnection(SelectionKey key) {
        try {
            key.cancel();
            key.channel().close();
        } catch (IOException ignored) {
        }
    }

    private static void closeQuietly(Closeable c) {
        if (c != null) {
            try {
                c.close();
            } catch (IOException ignored) {
            }
        }
    }
}
