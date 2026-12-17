package org.traccar.broadcast;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.embedded.RedisServer;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

public class RedisBroadcastServiceTest {

    private int port;
    private RedisServer redisServer;
    private ExecutorService executorService;
    private final List<RedisBroadcastService> services = new ArrayList<>();

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private void startRedis() {
        try {
            redisServer = new RedisServer(port);
            redisServer.start();
        } catch (Exception e) {
            assumeTrue(false, "Embedded Redis is not available on this platform: " + e.getMessage());
        }
    }

    private RedisBroadcastService createService(Set<Long> received) throws IOException {
        var service = new RedisBroadcastService(
                URI.create("redis://localhost:" + port), 100_000, 1000, executorService, new ObjectMapper());
        service.registerListener(new BroadcastInterface() {
            @Override
            public void updateCommand(boolean local, long deviceId) {
                received.add(deviceId);
            }
        });
        service.start();
        services.add(service);
        return service;
    }

    private static void waitFor(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!condition.getAsBoolean() && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
    }

    @BeforeEach
    public void setUp() throws IOException {
        port = freePort();
        executorService = Executors.newCachedThreadPool();
        startRedis();
    }

    @AfterEach
    public void tearDown() throws IOException {
        services.forEach(RedisBroadcastService::stop);
        executorService.shutdownNow();
        if (redisServer != null) {
            redisServer.stop();
        }
    }

    @Test
    public void testConcurrentPublish() throws Exception {
        Set<Long> received = ConcurrentHashMap.newKeySet();
        var sender = createService(ConcurrentHashMap.newKeySet());
        var receiver = createService(received);
        waitFor(() -> sender.isSubscribed() && receiver.isSubscribed(), 5000);
        assertTrue(receiver.isSubscribed());

        int threads = 32;
        int perThread = 1000;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        for (int t = 0; t < threads; t++) {
            long base = (long) t * perThread;
            executorService.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < perThread; i++) {
                        sender.updateCommand(true, base + i);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        assertTrue(done.await(30, TimeUnit.SECONDS));

        int expected = threads * perThread;
        waitFor(() -> received.size() == expected, 30_000);
        assertEquals(expected, received.size());
        assertEquals(0, sender.getDropped());
        assertEquals(expected, sender.getPublished());
    }

    @Test
    public void testRedisRestart() throws Exception {
        Set<Long> received = ConcurrentHashMap.newKeySet();
        var sender = createService(ConcurrentHashMap.newKeySet());
        var receiver = createService(received);
        waitFor(receiver::isSubscribed, 5000);

        sender.updateCommand(true, 1);
        waitFor(() -> received.contains(1L), 5000);
        assertTrue(received.contains(1L));

        redisServer.stop();
        waitFor(() -> !receiver.isSubscribed(), 5000);
        assertTrue(!receiver.isSubscribed());

        // Published while Redis is down: kept by the sender and retried
        sender.updateCommand(true, 2);
        Thread.sleep(1000);

        startRedis();
        waitFor(receiver::isSubscribed, 40_000);
        assertTrue(receiver.isSubscribed(), "subscriber did not reconnect after Redis restart");

        sender.updateCommand(true, 3);
        waitFor(() -> received.contains(3L), 40_000);
        assertTrue(received.contains(3L), "message after restart was not delivered");
    }

}
