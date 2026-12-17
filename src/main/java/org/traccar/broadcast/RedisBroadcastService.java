/*
 * Copyright 2023 - 2024 Anton Tananaev (anton@traccar.org)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.traccar.broadcast;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.traccar.config.Config;
import org.traccar.config.Keys;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.JedisPubSub;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.exceptions.JedisException;

/**
 * Redis pub/sub based broadcast.
 *
 * <p>Publishing never happens on the caller thread. Messages are put on a bounded queue and a single sender thread
 * publishes them in order through a {@link JedisPool}, so callers (protocol handlers holding the
 * {@code ConnectionManager} lock) are never blocked by Redis and a broken connection is replaced automatically.
 *
 * <p>The subscriber runs in its own loop and subscribes again with exponential backoff whenever the connection is
 * lost. A watchdog pings the subscription so a half-open TCP connection is detected and replaced as well.
 */
public class RedisBroadcastService extends BaseBroadcastService {

    private static final Logger LOGGER = LoggerFactory.getLogger(RedisBroadcastService.class);

    static final String CHANNEL = "traccar";

    private static final int BATCH_SIZE = 500;
    private static final long MIN_BACKOFF_MS = 500;
    private static final long MAX_BACKOFF_MS = 30_000;
    private static final long LOG_INTERVAL_MS = 60_000;

    private final ObjectMapper objectMapper;
    private final ExecutorService executorService;
    private final URI uri;
    private final String id = UUID.randomUUID().toString();

    private final BlockingQueue<String> queue;
    private final JedisPool pool;
    private final long pingIntervalMs;

    private volatile boolean running;
    private volatile Jedis subscriberConnection;
    private volatile JedisPubSub subscriberPubSub;
    private volatile long subscriberLastActivity;

    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong published = new AtomicLong();
    private volatile long lastDropLog;

    public RedisBroadcastService(
            Config config, ExecutorService executorService, ObjectMapper objectMapper) throws IOException {
        this(URI.create(config.getString(Keys.BROADCAST_ADDRESS)),
                config.getInteger(Keys.BROADCAST_REDIS_QUEUE_SIZE),
                config.getLong(Keys.BROADCAST_REDIS_PING_INTERVAL) * 1000,
                executorService, objectMapper);
    }

    RedisBroadcastService(
            URI uri, int queueSize, long pingIntervalMs,
            ExecutorService executorService, ObjectMapper objectMapper) throws IOException {
        this.uri = uri;
        this.executorService = executorService;
        this.objectMapper = objectMapper;
        this.pingIntervalMs = pingIntervalMs;
        this.queue = new ArrayBlockingQueue<>(queueSize);

        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(4);
        poolConfig.setMaxIdle(2);
        poolConfig.setMinIdle(0);
        poolConfig.setMaxWait(java.time.Duration.ofSeconds(2));
        pool = new JedisPool(poolConfig, uri);

        // Validate the address at startup like before, but do not keep the connection
        try (Jedis jedis = pool.getResource()) {
            jedis.ping();
            LOGGER.info("Redis broadcast connected to {}:{}", uri.getHost(), uri.getPort());
        } catch (JedisException e) {
            pool.close();
            throw new IOException(e);
        }
    }

    @Override
    public boolean singleInstance() {
        return false;
    }

    @Override
    protected void sendMessage(BroadcastMessage message) {
        String payload;
        try {
            payload = id + ":" + objectMapper.writeValueAsString(message);
        } catch (JsonProcessingException e) {
            LOGGER.warn("Broadcast serialization failed", e);
            return;
        }
        if (!queue.offer(payload)) {
            long count = dropped.incrementAndGet();
            long now = System.currentTimeMillis();
            if (now - lastDropLog >= LOG_INTERVAL_MS) {
                lastDropLog = now;
                LOGGER.warn("Broadcast queue full, dropped {} messages so far", count);
            }
        }
    }

    @Override
    public void start() throws IOException {
        running = true;
        executorService.submit(sender);
        executorService.submit(receiver);
        if (pingIntervalMs > 0) {
            executorService.submit(watchdog);
        }
    }

    @Override
    public void stop() {
        running = false;
        closeSubscriber();
        pool.close();
    }

    long getDropped() {
        return dropped.get();
    }

    long getPublished() {
        return published.get();
    }

    boolean isSubscribed() {
        JedisPubSub pubSub = subscriberPubSub;
        return pubSub != null && pubSub.isSubscribed();
    }

    private void closeSubscriber() {
        Jedis connection = subscriberConnection;
        if (connection != null) {
            try {
                connection.disconnect();
            } catch (RuntimeException e) {
                LOGGER.debug("Subscriber disconnect failed", e);
            }
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private final Runnable sender = new Runnable() {
        @Override
        public void run() {
            Thread.currentThread().setName("redis-broadcast-sender");
            List<String> batch = new ArrayList<>(BATCH_SIZE);
            long backoff = MIN_BACKOFF_MS;
            long failedSince = 0;
            long lastFailureLog = 0;
            while (running && !Thread.currentThread().isInterrupted()) {
                try {
                    if (batch.isEmpty()) {
                        String first = queue.poll(1, TimeUnit.SECONDS);
                        if (first == null) {
                            continue;
                        }
                        batch.add(first);
                        queue.drainTo(batch, BATCH_SIZE - 1);
                    }
                    publishBatch(batch);
                    published.addAndGet(batch.size());
                    batch.clear();
                    if (failedSince != 0) {
                        LOGGER.info("Broadcast publish recovered after {} ms",
                                System.currentTimeMillis() - failedSince);
                        failedSince = 0;
                    }
                    backoff = MIN_BACKOFF_MS;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (JedisException e) {
                    long now = System.currentTimeMillis();
                    if (failedSince == 0) {
                        failedSince = now;
                        lastFailureLog = now;
                        LOGGER.warn("Broadcast publish failed, retrying with backoff", e);
                    } else if (now - lastFailureLog >= LOG_INTERVAL_MS) {
                        lastFailureLog = now;
                        LOGGER.warn("Broadcast publish still failing for {} ms - {}",
                                now - failedSince, e.getMessage());
                    }
                    // Keep the failed batch, but do not let it grow unbounded: newer messages are more useful
                    if (queue.remainingCapacity() == 0) {
                        dropped.addAndGet(batch.size());
                        batch.clear();
                    }
                    sleep(backoff);
                    backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
                }
            }
        }
    };

    private void publishBatch(List<String> batch) {
        // A connection that was broken by a Redis restart is detected on first use and destroyed by the pool when
        // returned, so a single immediate retry is enough to recover in the common case
        for (int attempt = 0;; attempt++) {
            try (Jedis jedis = pool.getResource()) {
                if (batch.size() == 1) {
                    jedis.publish(CHANNEL, batch.get(0));
                } else {
                    Pipeline pipeline = jedis.pipelined();
                    for (String payload : batch) {
                        pipeline.publish(CHANNEL, payload);
                    }
                    pipeline.sync();
                }
                return;
            } catch (JedisException e) {
                if (attempt >= 1) {
                    throw e;
                }
            }
        }
    }

    private final Runnable receiver = new Runnable() {
        @Override
        public void run() {
            Thread.currentThread().setName("redis-broadcast-receiver");
            long backoff = MIN_BACKOFF_MS;
            while (running && !Thread.currentThread().isInterrupted()) {
                JedisPubSub pubSub = new JedisPubSub() {
                    @Override
                    public void onSubscribe(String messageChannel, int subscribedChannels) {
                        subscriberLastActivity = System.currentTimeMillis();
                        LOGGER.info("Broadcast subscribed to Redis channel {}", messageChannel);
                    }

                    @Override
                    public void onPong(String pattern) {
                        subscriberLastActivity = System.currentTimeMillis();
                    }

                    @Override
                    public void onMessage(String messageChannel, String message) {
                        subscriberLastActivity = System.currentTimeMillis();
                        try {
                            String[] parts = message.split(":", 2);
                            if (messageChannel.equals(CHANNEL) && parts.length == 2 && !id.equals(parts[0])) {
                                handleMessage(objectMapper.readValue(parts[1], BroadcastMessage.class));
                            }
                        } catch (Exception e) {
                            LOGGER.warn("Broadcast handleMessage failed", e);
                        }
                    }
                };
                long attemptStart = System.currentTimeMillis();
                try (Jedis jedis = new Jedis(uri)) {
                    subscriberConnection = jedis;
                    subscriberPubSub = pubSub;
                    jedis.subscribe(pubSub, CHANNEL); // blocks until the connection is lost or closed
                    backoff = MIN_BACKOFF_MS;
                } catch (JedisException e) {
                    if (!running) {
                        break;
                    }
                    if (subscriberLastActivity >= attemptStart) {
                        LOGGER.warn("Broadcast subscriber disconnected, reconnecting in {} ms - {}",
                                backoff, e.getMessage());
                    } else {
                        LOGGER.warn("Broadcast subscriber connect failed, retrying in {} ms - {}",
                                backoff, e.getMessage());
                    }
                } finally {
                    subscriberConnection = null;
                    subscriberPubSub = null;
                }
                if (running) {
                    sleep(backoff);
                    backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
                }
            }
            LOGGER.info("Broadcast subscriber stopped");
        }
    };

    private final Runnable watchdog = new Runnable() {
        @Override
        public void run() {
            Thread.currentThread().setName("redis-broadcast-watchdog");
            while (running && !Thread.currentThread().isInterrupted()) {
                sleep(pingIntervalMs);
                JedisPubSub pubSub = subscriberPubSub;
                if (!running || pubSub == null || !pubSub.isSubscribed()) {
                    continue;
                }
                long silence = System.currentTimeMillis() - subscriberLastActivity;
                if (silence > pingIntervalMs * 3) {
                    LOGGER.warn("Broadcast subscriber silent for {} ms, forcing reconnect", silence);
                    closeSubscriber();
                    continue;
                }
                try {
                    pubSub.ping();
                } catch (RuntimeException e) {
                    LOGGER.warn("Broadcast subscriber ping failed, forcing reconnect - {}", e.getMessage());
                    closeSubscriber();
                }
            }
        }
    };

}
