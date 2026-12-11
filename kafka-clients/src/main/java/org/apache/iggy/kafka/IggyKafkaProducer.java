/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iggy.kafka;

import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.kafka.RecordCodec.KafkaRecord;
import org.apache.iggy.kafka.RecordCodec.Window;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.SendMessagesResponse;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.utils.Utils;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * A {@link Producer} that writes to Apache Iggy.
 *
 * <p>Use it in place of {@code KafkaProducer}: the constructors take the same arguments, and
 * {@code bootstrap.servers}, {@code key.serializer}, {@code value.serializer}, {@code linger.ms}
 * {@code buffer.memory}, {@code max.block.ms} and {@code client.id} keep their Kafka meaning. Records
 * are batched per partition on a background thread, and callbacks run on that thread, as they do in
 * Kafka. When {@code buffer.memory} bytes are waiting to be sent, {@code send} blocks for up to
 * {@code max.block.ms} and then fails the record with a {@link TimeoutException}.
 *
 * <p>An Iggy send request carries one partition. The sender keeps up to
 * {@code iggy.producer.max.in.flight} requests in flight together (32 by default), at most one per
 * partition, so records stay in order within a partition, as in Kafka. Sends go over a second,
 * asynchronous Iggy connection, which allows requests in flight together; {@code 1} sends one request
 * at a time.
 *
 * <p>Keyed records go to {@code murmur2(key) % partitions}, the same partition Kafka's default
 * partitioner picks, using a partition count refreshed every {@code metadata.max.age.ms}. Unkeyed
 * records stick to one partition until {@code batch.size} bytes (16384 by default) have gone to it,
 * then move to another chosen at random, as Kafka's default partitioner does without its adaptive
 * weighting. When {@code batch.size} is set, one send request carries at most that many bytes of a
 * partition's records, at least one record; otherwise up to 4 MiB, because an Iggy request carries one
 * partition rather than Kafka's many. Transactions are not supported.
 */
public class IggyKafkaProducer<K, V> implements Producer<K, V> {

    /** Waiting record bytes, across partitions, at which the sender stops lingering. */
    private static final long MAX_ROUND_BYTES = 4L * 1024 * 1024;
    /** Most bytes in one send request; a partition with more waiting sends the rest in its next request. */
    private static final long MAX_REQUEST_BYTES = 4L * 1024 * 1024;
    /** Kafka's default batch.size, where an unkeyed topic moves to another partition when it is not set. */
    private static final long DEFAULT_BATCH_SIZE = 16_384;

    static final String MAX_IN_FLIGHT = "iggy.producer.max.in.flight";
    /** The most this library allows; the SDK's own default limit on pending operations is the same. */
    private static final int MAX_IN_FLIGHT_LIMIT = 256;

    /** Longest the sender waits for something to do before it checks whether the producer was closed. */
    private static final long MAX_IDLE_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    private static final Duration ABANDON_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(10);
    /** Most records the sender drains under one queue lock; the byte cap is checked after each chunk. */
    private static final int DRAIN_CHUNK = 64;

    private static final String GROUP = "producer-metrics";
    /** Per-record overhead counted against the buffer: the Iggy message header plus the mapping version header. */
    private static final int RECORD_OVERHEAD = MessageHeader.SIZE + 16;

    private final IggyConnection connection;
    /** The connection the sends go over, with requests in flight together. */
    private final AsyncIggyTcpClient sends;

    private final int maxInFlight;
    /** Bytes per request: batch.size when set, up to MAX_REQUEST_BYTES. */
    private final long maxRequestBytes;
    /**
     * batch.size, else Kafka's default: the bytes a partition sends without lingering further, and that an
     * unkeyed topic sends to one partition before it moves on.
     */
    private final long batchBytes;

    private final Map<String, Sticky> sticky = new ConcurrentHashMap<>();
    private final Serializer<K> keySerializer;
    private final Serializer<V> valueSerializer;
    private final long lingerMs;
    private final long bufferMemory;
    private final long maxBlockMs;
    private final boolean autoCreateTopics;
    /** Records from send(), and Sent results from the SDK's event loop, for the sender thread. */
    private final BlockingQueue<Object> queue = new LinkedBlockingQueue<>();
    // The sender thread's own state.
    /** Records waiting to be sent, per partition, in the order send() took them. */
    private final Map<TopicPartition, Waiting> waiting = new LinkedHashMap<>();

    private long waitingBytes;
    /** Partitions with a request in flight; each waits for it before its next one. */
    private final Set<TopicPartition> busy = new HashSet<>();

    private int sending;
    /** Set when close(timeout) ran out of time: nothing more is sent, and queued records fail. */
    private boolean forced;

    private final Object inFlightLock = new Object();
    private final Thread sender;
    private final ClientMetrics metrics;
    private final Sensor sendSensor;
    private final Sensor errorSensor;
    private final Sensor latencySensor;
    private long inFlight;
    private long bufferedBytes;
    private volatile boolean closed;
    /** Set when close() runs on the sender thread itself, which then closes the resources as it ends. */
    private volatile boolean closeOnSenderExit;

    public IggyKafkaProducer(Properties properties) {
        this(IggyKafkaConfig.toMap(properties), null, null);
    }

    public IggyKafkaProducer(Properties properties, Serializer<K> keySerializer, Serializer<V> valueSerializer) {
        this(IggyKafkaConfig.toMap(properties), keySerializer, valueSerializer);
    }

    public IggyKafkaProducer(Map<String, Object> configs) {
        this(configs, null, null);
    }

    public IggyKafkaProducer(Map<String, Object> configs, Serializer<K> keySerializer, Serializer<V> valueSerializer) {
        IggyKafkaConfig config = new IggyKafkaConfig(configs);
        this.keySerializer = keySerializer != null ? keySerializer : Plugins.create(config, "key.serializer", true);
        this.valueSerializer =
                valueSerializer != null ? valueSerializer : Plugins.create(config, "value.serializer", false);
        this.lingerMs = config.longValue("linger.ms", 5);
        this.bufferMemory = config.longValue("buffer.memory", 32 * 1024 * 1024L);
        this.maxBlockMs = config.longValue("max.block.ms", 60_000);
        this.autoCreateTopics = config.autoCreateTopics();
        Object rawInFlight = config.raw(MAX_IN_FLIGHT);
        long inFlightValue = config.longValue(MAX_IN_FLIGHT, 32);
        if (inFlightValue < 1 || inFlightValue > MAX_IN_FLIGHT_LIMIT) {
            throw new ConfigException(MAX_IN_FLIGHT, rawInFlight, "must be between 1 and " + MAX_IN_FLIGHT_LIMIT);
        }
        this.maxInFlight = (int) inFlightValue;
        Object rawBatchSize = config.raw("batch.size");
        long batchSize = config.longValue("batch.size", DEFAULT_BATCH_SIZE);
        if (batchSize < 0) {
            throw new ConfigException("batch.size", rawBatchSize, "must be at least 0");
        }
        // 0 turns batching off in Kafka: each record goes alone, which a 1-byte limit gives here too.
        this.batchBytes = Math.max(1, batchSize);
        this.maxRequestBytes = rawBatchSize == null ? MAX_REQUEST_BYTES : Math.min(MAX_REQUEST_BYTES, batchBytes);
        this.connection = new IggyConnection(config);
        try {
            this.sends = connection.openAsync(maxInFlight, Math.max(64L * 1024 * 1024, 2 * bufferMemory));
        } catch (RuntimeException e) {
            connection.close();
            throw e;
        }
        String clientId = config.string("client.id", "iggy-producer");
        this.metrics = new ClientMetrics(clientId);
        this.sendSensor = metrics.totalAndRate(GROUP, "record-send", "records sent");
        this.errorSensor = metrics.totalAndRate(GROUP, "record-error", "records that failed to send");
        this.latencySensor = metrics.average(GROUP, "request-latency", "send request latency in ms");
        metrics.gauge(GROUP, "buffer-available-bytes", "Buffer memory not in use", this::bufferAvailable);
        this.sender = new Thread(this::runSender, "iggy-kafka-producer-network-thread | " + clientId);
        this.sender.setDaemon(true);
        this.sender.start();
    }

    @Override
    public Future<RecordMetadata> send(ProducerRecord<K, V> record) {
        return send(record, null);
    }

    /**
     * As {@code KafkaProducer.send}: a closed producer throws, everything else fails the record's
     * future, including a partition the topic does not have. A timestamp Iggy cannot store fails the
     * record here, so the sender thread never meets one.
     */
    @Override
    public Future<RecordMetadata> send(ProducerRecord<K, V> record, Callback callback) {
        if (closed) {
            throw new IllegalStateException("Cannot perform operation after producer has been closed");
        }
        byte[] key;
        byte[] value;
        try {
            key = keySerializer.serialize(record.topic(), record.headers(), record.key());
            value = valueSerializer.serialize(record.topic(), record.headers(), record.value());
        } catch (RuntimeException e) {
            throw new SerializationException("Can't serialize record for topic " + record.topic(), e);
        }
        CompletableFuture<RecordMetadata> future = new CompletableFuture<>();
        try {
            long timestamp = record.timestamp() != null ? record.timestamp() : System.currentTimeMillis();
            RecordCodec.timestampIn(timestamp); // Refused here, so the sender thread never meets one.
            KafkaRecord kafkaRecord = KafkaRecord.of(key, value, record.headers(), timestamp);
            int size = size(kafkaRecord);
            int partition = partition(record, key, size);
            boolean movable = record.partition() == null && key == null;
            enqueue(new Pending(
                    new TopicPartition(record.topic(), partition), kafkaRecord, size, future, callback, movable));
        } catch (InterruptException | ClosedWhileSending | IllegalArgumentException | IllegalStateException e) {
            throw e; // Kafka throws these from send() rather than failing the record.
        } catch (RuntimeException e) {
            return fail(future, callback, record, e);
        }
        return future;
    }

    private long bufferAvailable() {
        synchronized (inFlightLock) {
            return bufferMemory - bufferedBytes;
        }
    }

    private static int size(KafkaRecord record) {
        long size = RECORD_OVERHEAD;
        size += record.key() == null ? 0 : record.key().length;
        size += record.value() == null ? 0 : record.value().length;
        for (Header header : record.headers()) {
            size += header.key().length() + (header.value() == null ? 0 : header.value().length);
        }
        return (int) Math.min(size, Integer.MAX_VALUE);
    }

    /**
     * Waits until the record fits in {@code buffer.memory}, as Kafka's accumulator does, then
     * queues it. The reservation and the queue add happen under the lock that close() takes, so a
     * record is either queued before the sender sees {@code closed} or refused.
     */
    private void enqueue(Pending pending) {
        int size = pending.size;
        if (size > bufferMemory) {
            throw new RecordTooLargeException("The message is " + size
                    + " bytes when serialized which is larger than the total memory buffer you have configured"
                    + " with the buffer.memory configuration.");
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(maxBlockMs);
        synchronized (inFlightLock) {
            while (bufferedBytes + size > bufferMemory && !closed) {
                long waitMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                if (waitMs <= 0) {
                    throw new TimeoutException(
                            "Failed to allocate memory within the configured max blocking time " + maxBlockMs + " ms.");
                }
                try {
                    inFlightLock.wait(waitMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptException(e);
                }
            }
            if (closed) {
                throw new ClosedWhileSending();
            }
            bufferedBytes += size;
            inFlight++;
            queue.add(pending);
        }
    }

    private int partition(ProducerRecord<K, V> record, byte[] key, int size) {
        int partitions = partitionCount(record.topic());
        if (record.partition() != null) {
            if (record.partition() >= partitions) {
                connection.invalidate(record.topic());
                partitions = partitionCount(record.topic());
            }
            if (record.partition() >= partitions) {
                throw new TimeoutException("Partition " + record.partition() + " of topic " + record.topic()
                        + " with partition count " + partitions + " is not present in metadata.");
            }
            return record.partition();
        }
        if (key != null) {
            return Utils.toPositive(Utils.murmur2(key)) % partitions;
        }
        return unkeyedPartition(record.topic(), partitions, size);
    }

    private int partitionCount(String topic) {
        int partitions = Math.toIntExact(connection.partitionCount(topic));
        if (partitions == 0) {
            connection.invalidate(topic);
            throw new TimeoutException("Topic " + topic + " has no partitions.");
        }
        return partitions;
    }

    private int unkeyedPartition(String topic, int partitions, int size) {
        return sticky.computeIfAbsent(topic, t -> new Sticky()).partition(partitions, size, batchBytes);
    }

    /**
     * The partition an unkeyed topic sends to now. It stays until {@code limit} bytes have gone to it,
     * then moves to another partition chosen at random, as Kafka's built-in partitioner does.
     */
    private static final class Sticky {
        private int partition = -1;
        private long bytes;

        synchronized int partition(int partitions, int size, long limit) {
            if (partition < 0 || partition >= partitions || bytes >= limit) {
                partition = next(partition, partitions);
                bytes = 0;
            }
            bytes += size;
            return partition;
        }

        private static int next(int current, int partitions) {
            ThreadLocalRandom random = ThreadLocalRandom.current();
            if (current < 0 || current >= partitions || partitions == 1) {
                return random.nextInt(partitions);
            }
            int other = random.nextInt(partitions - 1); // Any partition but the current one.
            return other >= current ? other + 1 : other;
        }
    }

    private Future<RecordMetadata> fail(
            CompletableFuture<RecordMetadata> future, Callback callback, ProducerRecord<K, V> record, Exception e) {
        Exception error = wrap(e);
        future.completeExceptionally(error);
        if (callback != null) {
            int p = record.partition() == null ? RecordMetadata.UNKNOWN_PARTITION : record.partition();
            callback.onCompletion(new RecordMetadata(new TopicPartition(record.topic(), p), -1, -1, -1, -1, -1), error);
        }
        return future;
    }

    /**
     * Takes records and send results as they arrive, and starts a request for each partition whose
     * records have waited {@code linger.ms} and that has none in flight, up to
     * {@code iggy.producer.max.in.flight}. A partition that finishes a request sends what waited
     * meanwhile at once, without lingering again.
     */
    private void runSender() {
        try {
            long idle = MAX_IDLE_NANOS;
            while (!closed || !queue.isEmpty() || !waiting.isEmpty() || sending > 0) {
                try {
                    Object first = queue.poll(idle, TimeUnit.NANOSECONDS);
                    if (first != null) {
                        drainReady(take(first));
                    }
                } catch (InterruptedException e) {
                    if (closed) {
                        // close(timeout) ran out of time: fail what is not sent instead of sending it,
                        // and wait only for the requests already in flight.
                        forced = true;
                        failUnsent();
                    }
                }
                idle = dispatch();
            }
        } finally {
            if (closeOnSenderExit) {
                closeResources();
            }
        }
    }

    /** Takes what is already queued, without waiting, until a round's worth of record bytes. */
    private void drainReady(long bytes) {
        List<Object> chunk = new ArrayList<>(DRAIN_CHUNK);
        while (bytes < MAX_ROUND_BYTES && queue.drainTo(chunk, DRAIN_CHUNK) > 0) {
            for (Object item : chunk) {
                bytes += take(item);
            }
            chunk.clear();
        }
    }

    /** Files a record under its partition, or finishes a send. Returns the record bytes taken. */
    private long take(Object item) {
        if (item instanceof Sent sent) {
            finish(sent);
            return 0;
        }
        Pending p = (Pending) item;
        if (forced) {
            complete(p, unknownOffset(p.partition, p), new KafkaException("Producer is closed forcefully."));
            return 0;
        }
        waiting.computeIfAbsent(p.partition, this::newWaiting).add(p);
        waitingBytes += p.size;
        return p.size;
    }

    private Waiting newWaiting(TopicPartition partition) {
        long now = System.nanoTime();
        // Behind a request, that request's round trip is the wait.
        return new Waiting(busy.contains(partition) ? now : now + TimeUnit.MILLISECONDS.toNanos(lingerMs));
    }

    private void failUnsent() {
        for (Waiting partition : waiting.values()) {
            for (Pending p : partition.records) {
                complete(p, unknownOffset(p.partition, p), new KafkaException("Producer is closed forcefully."));
            }
        }
        waiting.clear();
        waitingBytes = 0;
        drainReady(0); // Queued records fail too, as forced is set; send results are taken.
    }

    /**
     * Starts a request for each partition whose records are due, or fill a batch, and that has none
     * in flight, within the limit. Returns how long, in nanoseconds, the sender can wait before the next one is due.
     */
    private long dispatch() {
        long idle = MAX_IDLE_NANOS;
        if (forced) {
            return idle;
        }
        boolean lingers = !closed && waitingBytes < MAX_ROUND_BYTES;
        long now = System.nanoTime();
        Map<TopicPartition, Waiting> leftover = new LinkedHashMap<>();
        Iterator<Map.Entry<TopicPartition, Waiting>> it = waiting.entrySet().iterator();
        while (it.hasNext() && sending < maxInFlight) {
            Map.Entry<TopicPartition, Waiting> entry = it.next();
            TopicPartition partition = entry.getKey();
            if (busy.contains(partition)) {
                continue;
            }
            Waiting waited = entry.getValue();
            long dueIn = waited.due - now;
            if (lingers && dueIn > 0 && waited.bytes < batchBytes) {
                idle = Math.min(idle, dueIn);
                continue;
            }
            ArrayDeque<Pending> records = waited.records;
            List<Pending> group = new ArrayList<>();
            long bytes = 0;
            while (!records.isEmpty() && (group.isEmpty() || bytes + records.peek().size <= maxRequestBytes)) {
                Pending p = records.poll();
                group.add(p);
                bytes += p.size;
            }
            it.remove();
            if (!records.isEmpty()) {
                waited.bytes -= bytes;
                waited.due = now;
                leftover.put(partition, waited);
            }
            waitingBytes -= bytes;
            start(partition, group);
            if (!records.isEmpty() && !busy.contains(partition)) {
                idle = 0; // Nothing in the group could be sent, so no result will wake the sender for the rest.
            }
        }
        // Behind the other partitions, so one with a backlog does not hold them up at the limit.
        waiting.putAll(leftover);
        return idle;
    }

    /** Converts a partition's records and sends them; the result comes back through the queue. */
    private void start(TopicPartition requested, List<Pending> group) {
        List<Message> messages = new ArrayList<>(group.size());
        List<KafkaRecord> batchRecords = new ArrayList<>(group.size());
        for (Pending p : group) {
            batchRecords.add(p.record);
        }
        // One window per send: Iggy holds origin timestamps at most u32::MAX microseconds apart.
        // send() refused every timestamp Iggy cannot hold, so this cannot throw.
        Window window = Window.of(batchRecords);
        Exception[] unconverted = new Exception[group.size()];
        for (int i = 0; i < group.size(); i++) {
            try {
                messages.add(RecordCodec.toMessage(group.get(i).record, window));
            } catch (RuntimeException e) {
                unconverted[i] = wrap(e);
            }
        }
        if (messages.isEmpty()) {
            finish(new Sent(requested, group, unconverted, 0, 0, null, null));
            return;
        }
        busy.add(requested);
        sending++;
        long started = System.nanoTime();
        int count = messages.size();
        try {
            Partitioning partitioning = Partitioning.partitionId((long) requested.partition());
            sends.messages()
                    .sendMessages(connection.streamId(), TopicId.of(requested.topic()), partitioning, messages)
                    .whenComplete((response, error) -> queue.add(new Sent(
                            requested, group, unconverted, count, System.nanoTime() - started, response, error)));
        } catch (RuntimeException e) {
            queue.add(new Sent(requested, group, unconverted, count, 0, null, e));
        }
    }

    /** Completes a request's records, in order, on the sender thread, and frees its partition. */
    private void finish(Sent sent) {
        TopicPartition tp = sent.requested;
        Exception error = null;
        boolean partitionGone = false;
        long baseOffset = -1;
        if (sent.messages > 0) {
            busy.remove(tp);
            sending--;
            Throwable failure =
                    sent.error instanceof CompletionException ce && ce.getCause() != null ? ce.getCause() : sent.error;
            if (failure == null) {
                latencySensor.record(sent.nanos / 1_000_000.0);
                SendMessagesResponse response = sent.response;
                if (response != null && !response.confirmations().isEmpty()) {
                    baseOffset = response.confirmations().get(0).baseOffset().longValue();
                }
            } else {
                partitionGone = failure instanceof IggyServerException server
                        && server.getRawErrorCode() == IggyErrorCode.PARTITION_NOT_FOUND.getCode();
                if (partitionGone) {
                    connection.invalidate(tp.topic());
                }
                error = failure instanceof Exception e ? e : new KafkaException(failure);
                abandonLostSend(error);
                error = wrap(error);
            }
        }
        List<Pending> group = sent.group;
        List<Pending> moving = new ArrayList<>();
        long bytes = 0;
        int index = 0;
        for (int i = 0; i < group.size(); i++) {
            Pending p = group.get(i);
            if (sent.unconverted[i] != null) {
                notify(p, unknownOffset(tp, p), sent.unconverted[i]);
            } else if (partitionGone && p.movable) {
                moving.add(p);
                continue;
            } else {
                RecordMetadata metadata = baseOffset < 0 ? unknownOffset(tp, p) : metadata(tp, p, baseOffset, index);
                notify(p, metadata, error);
                index++;
            }
            bytes += p.size;
        }
        // Counted and released once per request, not once per record.
        int failed = group.size() - sent.messages;
        if (failed > 0) {
            errorSensor.record(failed);
        }
        int completed = sent.messages - moving.size();
        if (completed > 0) {
            (error == null ? sendSensor : errorSensor).record(completed);
        }
        release(group.size() - moving.size(), bytes);
        moving.forEach(this::move);
    }

    /** Sends an unkeyed record to another partition, once, when the one it was sent to is gone. */
    private void move(Pending p) {
        TopicPartition tp;
        try {
            String topic = p.partition.topic();
            tp = new TopicPartition(topic, unkeyedPartition(topic, partitionCount(topic), p.size));
        } catch (RuntimeException e) {
            complete(p, unknownOffset(p.partition, p), wrap(e));
            return;
        }
        take(new Pending(tp, p.record, p.size, p.future, p.callback, false));
    }

    /**
     * The SDK keeps a send whose reply was lost and refuses later sends to its partition until the send is
     * abandoned. Abandoning accepts that it may or may not have been stored, which the callback reports.
     * It runs before the partition's next request starts, as both run on the sender thread.
     */
    private void abandonLostSend(Exception e) {
        Throwable cause = e instanceof IggyOperationException ? e : e.getCause();
        if (cause instanceof IggyOperationException lost && lost.getErrorCode() == IggyErrorCode.OPERATION_UNCERTAIN) {
            try {
                sends.abandonOperation(lost.getOperationId()).get(ABANDON_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                e.addSuppressed(interrupted);
            } catch (ExecutionException | java.util.concurrent.TimeoutException abandonFailed) {
                e.addSuppressed(abandonFailed);
            }
        }
    }

    private static RecordMetadata metadata(TopicPartition tp, Pending p, long baseOffset, int index) {
        byte[] key = p.record.key();
        byte[] value = p.record.value();
        return new RecordMetadata(
                tp,
                baseOffset,
                index,
                p.record.timestamp(),
                key == null ? -1 : key.length,
                value == null ? -1 : value.length);
    }

    private static RecordMetadata unknownOffset(TopicPartition tp, Pending p) {
        return metadata(tp, p, -1, -1);
    }

    private void complete(Pending p, RecordMetadata metadata, Exception error) {
        notify(p, metadata, error);
        (error == null ? sendSensor : errorSensor).record(1);
        release(1, p.size);
    }

    /** Callers get Kafka exceptions, as from KafkaProducer. */
    private static Exception wrap(Exception e) {
        return e instanceof KafkaException ? e : new KafkaException(e.getMessage(), e);
    }

    /** Completes the future and runs the callback, without touching the buffer accounting. */
    private static void notify(Pending p, RecordMetadata metadata, Exception error) {
        try {
            if (error == null) {
                p.future.complete(metadata);
            } else {
                p.future.completeExceptionally(error);
            }
            if (p.callback != null) {
                p.callback.onCompletion(metadata, error);
            }
        } catch (RuntimeException e) {
            // A failing user callback must not stop the sender thread; Kafka logs and carries on.
        }
    }

    private void release(int records, long bytes) {
        synchronized (inFlightLock) {
            inFlight -= records;
            bufferedBytes -= bytes;
            inFlightLock.notifyAll();
        }
    }

    @Override
    public void flush() {
        if (Thread.currentThread() == sender) {
            throw new KafkaException(
                    "KafkaProducer.flush() invocation inside a callback is not permitted because it may lead to deadlock.");
        }
        synchronized (inFlightLock) {
            while (inFlight > 0) {
                try {
                    inFlightLock.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptException(e);
                }
            }
        }
    }

    @Override
    public List<PartitionInfo> partitionsFor(String topic) {
        return connection.partitionsFor(topic, autoCreateTopics);
    }

    @Override
    public Map<MetricName, ? extends Metric> metrics() {
        return metrics.all();
    }

    @Override
    public void close() {
        close(Duration.ofMillis(Long.MAX_VALUE));
    }

    /**
     * Sends what is queued for up to the timeout, then fails the rest, as {@code KafkaProducer}
     * does. Called from a {@link Callback}, it ignores the timeout and returns at once, and the
     * sender thread it runs on sends everything still queued, then closes the connection itself.
     * {@code KafkaProducer} instead treats a close from a callback as a zero timeout and fails the
     * queued records.
     */
    @Override
    public void close(Duration timeout) {
        synchronized (inFlightLock) {
            if (closed) {
                return;
            }
            closed = true;
            inFlightLock.notifyAll(); // Release any send() waiting for buffer space.
        }
        if (Thread.currentThread() == sender) {
            closeOnSenderExit = true;
            return;
        }
        try {
            sender.join(Math.max(1, Math.min(timeout.toMillis(), Long.MAX_VALUE / 2)));
            if (sender.isAlive()) {
                // The sender fails the queued records on this interrupt and exits once the request
                // in flight, if any, is answered or times out.
                sender.interrupt();
                sender.join();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            closeResources();
        }
    }

    private void closeResources() {
        Utils.closeQuietly(keySerializer, "key serializer");
        Utils.closeQuietly(valueSerializer, "value serializer");
        // Started together, as each takes the SDK's two second shutdown.
        CompletableFuture<Void> sendsClosed = sends.close();
        connection.close();
        try {
            sendsClosed.get(CLOSE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | java.util.concurrent.TimeoutException e) {
            // Best effort, as for the blocking connection.
        }
        metrics.close();
    }

    @Override
    public void initTransactions() {
        throw IggyKafkaConfig.unsupported("Transactions");
    }

    @Override
    public void beginTransaction() {
        throw IggyKafkaConfig.unsupported("Transactions");
    }

    @Override
    public void sendOffsetsToTransaction(
            Map<TopicPartition, OffsetAndMetadata> offsets, ConsumerGroupMetadata groupMetadata) {
        throw IggyKafkaConfig.unsupported("Transactions");
    }

    /** From the kafka-clients 3.x interface, removed in 4.0. */
    @Deprecated
    public void sendOffsetsToTransaction(Map<TopicPartition, OffsetAndMetadata> offsets, String consumerGroupId) {
        throw IggyKafkaConfig.unsupported("Transactions");
    }

    @Override
    public void commitTransaction() {
        throw IggyKafkaConfig.unsupported("Transactions");
    }

    @Override
    public void abortTransaction() {
        throw IggyKafkaConfig.unsupported("Transactions");
    }

    @Override
    public void registerMetricForSubscription(KafkaMetric metric) {}

    @Override
    public void unregisterMetricFromSubscription(KafkaMetric metric) {}

    @Override
    public Uuid clientInstanceId(Duration timeout) {
        throw new IllegalStateException("Client telemetry is not available with Iggy");
    }

    /** What KafkaProducer throws from send() when close() runs while the send waits for buffer space. */
    private static final class ClosedWhileSending extends KafkaException {
        ClosedWhileSending() {
            super("Producer closed while send in progress");
        }
    }

    /**
     * A finished send, handed from the SDK's event loop to the sender thread. {@code messages} is 0 when
     * no record of the group could be converted, so nothing was sent.
     */
    private record Sent(
            TopicPartition requested,
            List<Pending> group,
            Exception[] unconverted,
            int messages,
            long nanos,
            SendMessagesResponse response,
            Throwable error) {}

    /** A partition's records waiting to be sent. */
    private static final class Waiting {
        private final ArrayDeque<Pending> records = new ArrayDeque<>();
        private long bytes;
        /** The {@link System#nanoTime} their linger ends. */
        private long due;

        Waiting(long due) {
            this.due = due;
        }

        void add(Pending p) {
            records.add(p);
            bytes += p.size;
        }
    }

    /** A record to send. {@code movable} records are unkeyed, and not yet moved off a deleted partition. */
    private record Pending(
            TopicPartition partition,
            KafkaRecord record,
            int size,
            CompletableFuture<RecordMetadata> future,
            Callback callback,
            boolean movable) {}
}
