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

import org.apache.iggy.client.async.reader.PartitionReader;
import org.apache.iggy.client.async.reader.ReadException;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.PollOptions;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;

import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

/**
 * Reads a consumer's topics with the Iggy SDK's {@link PartitionReader}, one reader per topic.
 *
 * <p>Each reader keeps deferred reads open on the server for all of its partitions together, so the
 * server answers as soon as any of them has messages, and the reader prefetches ahead of the
 * consumer. A group reader joins the Iggy consumer group itself and follows the member's
 * assignment. A standalone reader reads the partitions it was given, for {@code assign()}.
 *
 * <p>The consumer keeps at most one {@link PartitionReader#next()} call open per topic. The
 * reader completes it on its own thread; everything else here runs on the consumer's thread.
 */
final class ReaderFetcher {

    private static final Duration BUILD_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(10);
    /** Where a standalone reader starts; the consumer seeks each partition to its position at once. */
    private static final PollingStrategy STANDALONE_START = PollingStrategy.offset(BigInteger.ZERO);

    private final IggyConnection connection;
    private final PollOptions options;
    private final Map<String, TopicReader> readers = new LinkedHashMap<>();

    ReaderFetcher(IggyConnection connection, long count, Duration maxWait, long maxBytes) {
        this.connection = connection;
        this.options = PollOptions.defaults()
                .withCount(count)
                .withMaxWait(maxWait)
                .withMinCount(1)
                .withMaxBytes(maxBytes)
                .withCommit(CommitPolicy.manual());
        options.validate();
    }

    private static final class TopicReader {
        final PartitionReader reader;
        /** The partitions of a standalone reader, or null for a group reader. */
        final Set<Integer> fixed;

        CompletableFuture<PolledMessages> pending;

        TopicReader(PartitionReader reader, Set<Integer> fixed) {
            this.reader = reader;
            this.fixed = fixed;
        }
    }

    boolean has(String topic) {
        return readers.containsKey(topic);
    }

    Set<String> topics() {
        return Set.copyOf(readers.keySet());
    }

    /** Joins the group on a topic through a new group reader, unless one is open. */
    void openGroup(String topic, String groupId) {
        if (readers.containsKey(topic)) {
            return;
        }
        PartitionReader reader = build(
                topic,
                connection.reader(topic, Consumer.group(ConsumerId.of(groupId))).options(options));
        readers.put(topic, new TopicReader(reader, null));
    }

    /**
     * Makes the standalone readers match a manual assignment: a topic whose partitions changed gets
     * a new reader. Returns the topics whose reader is new, so the caller seeks their partitions.
     */
    Set<String> syncStandalone(Collection<TopicPartition> assigned, Consumer consumer) {
        Map<String, Set<Integer>> wanted = new LinkedHashMap<>();
        for (TopicPartition tp : assigned) {
            wanted.computeIfAbsent(tp.topic(), t -> new LinkedHashSet<>()).add(tp.partition());
        }
        for (String topic : List.copyOf(readers.keySet())) {
            Set<Integer> partitions = wanted.get(topic);
            if (partitions == null || !partitions.equals(readers.get(topic).fixed)) {
                close(topic);
            }
        }
        Set<String> opened = new LinkedHashSet<>();
        wanted.forEach((topic, partitions) -> {
            if (readers.containsKey(topic)) {
                return;
            }
            List<Long> ids = partitions.stream().map(Integer::longValue).toList();
            PartitionReader reader = build(
                    topic,
                    connection
                            .reader(topic, consumer)
                            .partitions(ids)
                            .start(STANDALONE_START)
                            .options(options));
            readers.put(topic, new TopicReader(reader, Set.copyOf(partitions)));
            opened.add(topic);
        });
        return opened;
    }

    private static PartitionReader build(String topic, org.apache.iggy.client.async.reader.PartitionReaderBuilder b) {
        try {
            return b.build().get(BUILD_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptException(e);
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            Throwable cause = e instanceof ExecutionException ? e.getCause() : e;
            throw new KafkaException("Failed to start an Iggy reader for topic " + topic, cause);
        }
    }

    /** The partitions the readers read now: a group member's current assignment, or the fixed ones. */
    Set<TopicPartition> partitions() {
        Set<TopicPartition> result = new LinkedHashSet<>();
        readers.forEach((topic, r) -> {
            for (Long id : r.reader.partitions()) {
                result.add(new TopicPartition(topic, id.intValue()));
            }
        });
        return result;
    }

    /**
     * Hands each finished {@code next()} to {@code deliver}, then opens the next one for every topic
     * that {@code blocked} does not hold back. A read error of a topic is handed over as well, with
     * a null batch.
     */
    void drain(
            BiConsumer<String, PolledMessages> deliver,
            BiConsumer<String, Throwable> failed,
            Predicate<String> blocked) {
        List<Map.Entry<String, Throwable>> errors = new ArrayList<>();
        readers.forEach((topic, r) -> {
            if (r.pending != null && r.pending.isDone()) {
                CompletableFuture<PolledMessages> done = r.pending;
                r.pending = null;
                try {
                    deliver.accept(topic, done.join());
                } catch (CancellationException e) {
                    // Cancelled before a seek; its batch stayed in the reader.
                } catch (CompletionException e) {
                    errors.add(Map.entry(topic, e.getCause()));
                }
            }
        });
        readers.forEach((topic, r) -> {
            if (r.pending == null && !blocked.test(topic)) {
                r.pending = r.reader.next();
            }
        });
        errors.forEach(e -> failed.accept(e.getKey(), e.getValue()));
    }

    /** Waits until a reader has a batch, {@code wake} completes, or the wait ends. */
    void await(long millis, CompletableFuture<Void> wake) {
        List<CompletableFuture<?>> waits = new ArrayList<>();
        waits.add(wake);
        readers.values().forEach(r -> {
            if (r.pending != null) {
                waits.add(r.pending);
            }
        });
        try {
            CompletableFuture.anyOf(waits.toArray(CompletableFuture[]::new)).get(millis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptException(e);
        } catch (TimeoutException | ExecutionException | CancellationException e) {
            // A timeout ends the wait; a failed read is reported by the next drain.
        }
    }

    /**
     * Points a partition's reader at an offset. The open {@code next()} of the topic is cancelled
     * first, so no batch read before the seek reaches the consumer: a batch it already holds is
     * handed to {@code deliver} first, while the consumer's position still matches it.
     *
     * @return whether the reader reads the partition and now starts at the offset
     */
    boolean seek(TopicPartition tp, long offset, BiConsumer<String, PolledMessages> deliver) {
        TopicReader r = readers.get(tp.topic());
        if (r == null || !r.reader.partitions().contains((long) tp.partition())) {
            return false; // Not read by this member yet; the consumer seeks once it is.
        }
        if (r.pending != null) {
            CompletableFuture<PolledMessages> pending = r.pending;
            r.pending = null;
            if (!pending.cancel(false)) {
                try {
                    deliver.accept(tp.topic(), pending.join());
                } catch (CancellationException | CompletionException e) {
                    // Nothing to hand over; a lasting read error shows up on the next read.
                }
            }
        }
        try {
            r.reader
                    .seek(tp.partition(), PollingStrategy.offset(BigInteger.valueOf(offset)))
                    .get(BUILD_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptException(e);
        } catch (ExecutionException | TimeoutException e) {
            if (!r.reader.partitions().contains((long) tp.partition())) {
                return false; // It left the assignment meanwhile; the next refresh revokes it.
            }
            Throwable cause = e instanceof ExecutionException ? e.getCause() : e;
            throw new KafkaException("Failed to move the Iggy reader of " + tp + " to offset " + offset, cause);
        }
    }

    /** Closes a topic's reader. A group reader leaves the group. */
    void close(String topic) {
        TopicReader r = readers.remove(topic);
        if (r == null) {
            return;
        }
        if (r.pending != null) {
            r.pending.cancel(false);
        }
        try {
            r.reader.closeAsync().get(CLOSE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException e) {
            // Best effort, as a group leave; the server drops the member when the session ends.
        }
    }

    void closeAll() {
        List.copyOf(readers.keySet()).forEach(this::close);
    }

    /** Whether a read error says the topic or partition is gone, so a refresh should follow. */
    static boolean isGone(Throwable error) {
        return error instanceof ReadException read
                && read.errorCode().isPresent()
                && IggyConnection.isGone(read.errorCode().getAsLong());
    }
}
