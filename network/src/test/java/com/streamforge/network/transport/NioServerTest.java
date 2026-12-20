package com.streamforge.network.transport;

import com.streamforge.common.protocol.ApiKeys;
import com.streamforge.common.protocol.RequestHeader;
import com.streamforge.common.protocol.ResponseHeader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.*;

class NioServerTest {

    private NioServer server;

    @BeforeEach
    void setUp() throws InterruptedException {
        server = new NioServer(0, this::echoHandler);
        server.start();
        server.awaitStarted();
    }

    @AfterEach
    void tearDown() {
        if (server != null) server.close();
    }

    private ByteBuffer echoHandler(ByteBuffer request) {
        RequestHeader header = RequestHeader.readFrom(request);
        byte[] payload = new byte[request.remaining()];
        request.get(payload);

        ByteBuffer response = ByteBuffer.allocate(ResponseHeader.SIZE_BYTES + payload.length);
        new ResponseHeader(header.correlationId()).writeTo(response);
        response.put(payload);
        response.flip();
        return response;
    }

    @Test
    void singleRequestResponse() {
        try (NioClient client = NioClient.connect("localhost", server.port())) {
            ByteBuffer request = buildRequest(ApiKeys.METADATA, 1, "ping".getBytes());
            ByteBuffer response = client.sendAndReceive(request);

            ResponseHeader header = ResponseHeader.readFrom(response);
            assertThat(header.correlationId()).isEqualTo(1);

            byte[] body = new byte[response.remaining()];
            response.get(body);
            assertThat(new String(body)).isEqualTo("ping");
        }
    }

    @Test
    void multipleSequentialRequests() {
        try (NioClient client = NioClient.connect("localhost", server.port())) {
            for (int i = 0; i < 50; i++) {
                ByteBuffer request = buildRequest(ApiKeys.PRODUCE, i, ("msg-" + i).getBytes());
                ByteBuffer response = client.sendAndReceive(request);

                ResponseHeader header = ResponseHeader.readFrom(response);
                assertThat(header.correlationId()).isEqualTo(i);

                byte[] body = new byte[response.remaining()];
                response.get(body);
                assertThat(new String(body)).isEqualTo("msg-" + i);
            }
        }
    }

    @Test
    void multipleConcurrentConnections() throws Exception {
        int clientCount = 20;
        int requestsPerClient = 10;
        ExecutorService executor = Executors.newFixedThreadPool(clientCount);
        ConcurrentLinkedQueue<String> results = new ConcurrentLinkedQueue<>();
        CountDownLatch startLatch = new CountDownLatch(1);

        List<Future<?>> futures = new ArrayList<>();
        for (int c = 0; c < clientCount; c++) {
            final int clientId = c;
            futures.add(executor.submit(() -> {
                try {
                    startLatch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                try (NioClient client = NioClient.connect("localhost", server.port())) {
                    for (int r = 0; r < requestsPerClient; r++) {
                        int corrId = clientId * 1000 + r;
                        String msg = "c" + clientId + "-r" + r;
                        ByteBuffer request = buildRequest(ApiKeys.FETCH, corrId, msg.getBytes());
                        ByteBuffer response = client.sendAndReceive(request);

                        ResponseHeader header = ResponseHeader.readFrom(response);
                        byte[] body = new byte[response.remaining()];
                        response.get(body);
                        results.add(header.correlationId() + ":" + new String(body));
                    }
                }
            }));
        }

        startLatch.countDown();
        for (Future<?> f : futures) f.get();
        executor.shutdown();

        assertThat(results).hasSize(clientCount * requestsPerClient);

        for (int c = 0; c < clientCount; c++) {
            for (int r = 0; r < requestsPerClient; r++) {
                int corrId = c * 1000 + r;
                String expected = corrId + ":c" + c + "-r" + r;
                assertThat(results).contains(expected);
            }
        }
    }

    @Test
    void correlationIdsPreserved() {
        try (NioClient client = NioClient.connect("localhost", server.port())) {
            int[] ids = {0, Integer.MAX_VALUE, 42, -1, 999};
            for (int id : ids) {
                ByteBuffer request = buildRequest(ApiKeys.HEARTBEAT, id, new byte[0]);
                ByteBuffer response = client.sendAndReceive(request);
                ResponseHeader header = ResponseHeader.readFrom(response);
                assertThat(header.correlationId()).isEqualTo(id);
            }
        }
    }

    @Test
    void largePayload() {
        byte[] data = new byte[256 * 1024];
        for (int i = 0; i < data.length; i++) data[i] = (byte) (i & 0xFF);

        try (NioClient client = NioClient.connect("localhost", server.port())) {
            ByteBuffer request = buildRequest(ApiKeys.PRODUCE, 7, data);
            ByteBuffer response = client.sendAndReceive(request);

            ResponseHeader header = ResponseHeader.readFrom(response);
            assertThat(header.correlationId()).isEqualTo(7);

            byte[] body = new byte[response.remaining()];
            response.get(body);
            assertThat(body).isEqualTo(data);
        }
    }

    @Test
    void serverHandlesClientDisconnect() throws InterruptedException {
        NioClient client = NioClient.connect("localhost", server.port());
        ByteBuffer request = buildRequest(ApiKeys.METADATA, 1, "test".getBytes());
        client.sendAndReceive(request);
        client.close();

        Thread.sleep(200);

        // Server should still accept new connections
        try (NioClient client2 = NioClient.connect("localhost", server.port())) {
            ByteBuffer response = client2.sendAndReceive(
                    buildRequest(ApiKeys.METADATA, 2, "alive".getBytes()));
            ResponseHeader header = ResponseHeader.readFrom(response);
            assertThat(header.correlationId()).isEqualTo(2);
        }
    }

    @Test
    void allApiKeysWork() {
        try (NioClient client = NioClient.connect("localhost", server.port())) {
            for (ApiKeys key : ApiKeys.values()) {
                ByteBuffer request = buildRequest(key, key.id(), "data".getBytes());
                ByteBuffer response = client.sendAndReceive(request);
                ResponseHeader header = ResponseHeader.readFrom(response);
                assertThat(header.correlationId()).isEqualTo(key.id());
            }
        }
    }

    @Test
    void serverPortIsNonZero() {
        assertThat(server.port()).isGreaterThan(0);
    }

    private static ByteBuffer buildRequest(ApiKeys apiKey, int correlationId, byte[] payload) {
        ByteBuffer buf = ByteBuffer.allocate(RequestHeader.SIZE_BYTES + payload.length);
        new RequestHeader(apiKey, (short) 0, correlationId).writeTo(buf);
        buf.put(payload);
        buf.flip();
        return buf;
    }
}
