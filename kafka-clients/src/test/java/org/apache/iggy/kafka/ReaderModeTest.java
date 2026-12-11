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

import com.github.dockerjava.api.model.Capability;
import com.github.dockerjava.api.model.Ulimit;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.user.GlobalPermissions;
import org.apache.iggy.user.Permissions;
import org.apache.iggy.user.UserStatus;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The consumer's reader mode: what it buffers, waits for and recovers from. */
class ReaderModeTest {

    private static GenericContainer<?> iggy;
    private static String bootstrap;

    @BeforeAll
    static void startIggy() {
        iggy = new GenericContainer<>(System.getProperty("iggy.image", "apache/iggy:0.10.0"))
                .withEnv("IGGY_ROOT_USERNAME", "iggy")
                .withEnv("IGGY_ROOT_PASSWORD", "iggy")
                .withEnv("IGGY_TCP_ADDRESS", "0.0.0.0:8090")
                .withEnv("IGGY_NODE_ADVERTISED_ADDRESS", "localhost")
                .withEnv("IGGY_SHARDING_CPU_ALLOCATION", "2")
                .withExposedPorts(8090)
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig()
                        .withCapAdd(Capability.SYS_NICE)
                        .withSecurityOpts(List.of("seccomp=unconfined"))
                        .withUlimits(List.of(new Ulimit("memlock", -1L, -1L))))
                .waitingFor(Wait.forLogMessage(".*Client listener \\(TCP\\) accepting.*", 1)
                        .withStartupTimeout(Duration.ofSeconds(60)));
        iggy.start();
        bootstrap = iggy.getHost() + ":" + iggy.getMappedPort(8090);
    }

    @AfterAll
    static void stopIggy() {
        if (iggy != null) {
            iggy.stop();
        }
    }

    private static Producer<String, String> producer() {
        Properties p = new Properties();
        p.put("bootstrap.servers", bootstrap);
        p.put("iggy.password", "iggy");
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());
        return new IggyKafkaProducer<>(p);
    }

    private static Properties consumerProps() {
        Properties p = new Properties();
        p.put("bootstrap.servers", bootstrap);
        p.put("iggy.password", "iggy");
        p.put("key.deserializer", StringDeserializer.class.getName());
        p.put("value.deserializer", StringDeserializer.class.getName());
        p.put("auto.offset.reset", "earliest");
        p.put("iggy.consumer.mode", "reader");
        return p;
    }

    private static TopicPartition partition() {
        return new TopicPartition("m-" + UUID.randomUUID().toString().substring(0, 8), 0);
    }

    private static double total(IggyKafkaConsumer<?, ?> consumer, String name) {
        return consumer.metrics().entrySet().stream()
                .filter(e -> e.getKey().name().equals(name))
                .mapToDouble(e -> (double) e.getValue().metricValue())
                .sum();
    }

    /** Polls slowly through a backlog and returns the most payload bytes it held. */
    private static double mostBuffered(Properties props, int recordBytes, int records, int polls) {
        TopicPartition tp = partition();
        try (Producer<String, String> producer = producer()) {
            for (int i = 0; i < records; i++) {
                producer.send(new ProducerRecord<>(tp.topic(), 0, null, "x".repeat(recordBytes)));
            }
            producer.flush();
        }
        props.put("max.poll.records", "1");
        double most = 0;
        try (var consumer = new IggyKafkaConsumer<String, String>(props)) {
            consumer.assign(List.of(tp));
            for (int i = 0; i < polls; i++) {
                consumer.poll(Duration.ofSeconds(1));
                double held = total(consumer, "bytes-consumed-total")
                        - total(consumer, "records-consumed-total") * recordBytes;
                most = Math.max(most, held);
            }
            assertTrue(total(consumer, "records-consumed-total") > polls * 0.9, "the polls returned records");
        }
        return most;
    }

    @Test
    @Timeout(60)
    void backlogIsBufferedUpToTheRecordLimit() {
        Properties props = consumerProps();
        props.put("iggy.fetch.max.records", "500");
        double held = mostBuffered(props, 100, 20_000, 2_000);
        assertTrue(held <= 2 * 500 * 100, "held " + held + " bytes");
    }

    @Test
    @Timeout(60)
    void backlogIsBufferedUpToTheByteLimit() {
        Properties props = consumerProps();
        props.put("max.partition.fetch.bytes", "100000");
        double held = mostBuffered(props, 1000, 5_000, 2_000);
        assertTrue(held <= 2 * 100_000, "held " + held + " bytes");
    }

    @Test
    @Timeout(30)
    void readsLargerThanTheDefaultPrefetchWork() throws Exception {
        TopicPartition tp = partition();
        try (Producer<String, String> producer = producer()) {
            producer.send(new ProducerRecord<>(tp.topic(), 0, null, "v")).get();
        }
        Properties props = consumerProps();
        props.put("max.partition.fetch.bytes", String.valueOf(32 * 1024 * 1024));
        try (var consumer = new IggyKafkaConsumer<String, String>(props)) {
            consumer.assign(List.of(tp));
            assertEquals(1, consumer.poll(Duration.ofSeconds(10)).count());
        }
    }

    @Test
    void badFetchLimitsFailBeforeConnecting() {
        for (String[] bad : new String[][] {
            {"iggy.fetch.max.records", "0"},
            {"iggy.fetch.max.records", "-1"},
            {"max.partition.fetch.bytes", "4294967296"}
        }) {
            Properties props = consumerProps();
            props.put("bootstrap.servers", "localhost:1");
            props.put(bad[0], bad[1]);
            assertThrows(
                    ConfigException.class, () -> new IggyKafkaConsumer<String, String>(props), bad[0] + "=" + bad[1]);
        }
    }

    @Test
    @Timeout(30)
    void zeroFetchWaitReadsWithoutDelay() throws Exception {
        TopicPartition tp = partition();
        try (Producer<String, String> producer = producer()) {
            producer.send(new ProducerRecord<>(tp.topic(), 0, null, "first")).get();
            Properties props = consumerProps();
            props.put("fetch.max.wait.ms", "0");
            try (var consumer = new IggyKafkaConsumer<String, String>(props)) {
                consumer.assign(List.of(tp));
                assertEquals(1, consumer.poll(Duration.ofSeconds(10)).count());
                long waited = 0;
                for (int i = 0; i < 5; i++) {
                    assertTrue(consumer.poll(Duration.ofMillis(100)).isEmpty());
                    producer.send(new ProducerRecord<>(tp.topic(), 0, null, "v" + i))
                            .get();
                    long sent = System.nanoTime();
                    assertEquals(1, consumer.poll(Duration.ofSeconds(10)).count());
                    waited += System.nanoTime() - sent;
                }
                long millis = TimeUnit.NANOSECONDS.toMillis(waited);
                assertTrue(millis < 1_000, "5 records took " + millis + " ms");
            }
        }
    }

    @Test
    @Timeout(90)
    void recreatedTopicIsReadFromItsStart() throws Exception {
        TopicPartition tp = partition();
        try (var consumer = new IggyKafkaConsumer<String, String>(consumerProps());
                IggyTcpClient admin = IggyTcpClient.builder()
                        .host(iggy.getHost())
                        .port(iggy.getMappedPort(8090))
                        .credentials("iggy", "iggy")
                        .buildAndLogin()) {
            try (Producer<String, String> producer = producer()) {
                for (int i = 0; i < 10; i++) {
                    producer.send(new ProducerRecord<>(tp.topic(), 0, null, "old" + i));
                }
                producer.flush();
            }
            consumer.assign(List.of(tp));
            int read = 0;
            while (read < 10) {
                read += consumer.poll(Duration.ofSeconds(1)).count();
            }

            admin.topics().deleteTopic(StreamId.of("kafka"), TopicId.of(tp.topic()));
            try (Producer<String, String> producer = producer()) {
                producer.send(new ProducerRecord<>(tp.topic(), 0, null, "new")).get();
            }
            String value = null;
            long deadline = System.currentTimeMillis() + 30_000;
            while (value == null && System.currentTimeMillis() < deadline) {
                try {
                    for (var record : consumer.poll(Duration.ofSeconds(1))) {
                        value = record.value();
                    }
                } catch (KafkaException e) {
                    // Each read that meets the change fails before the consumer starts over.
                }
            }
            assertEquals("new", value);
        }
    }

    private static Optional<Permissions> permissions(boolean poll) {
        return Optional.of(new Permissions(
                new GlobalPermissions(false, true, false, false, false, poll, false, poll, poll, false), Map.of()));
    }

    /** The SDK gives up on a partition after six refusals with growing pauses, which takes about 30 s. */
    @Test
    @Timeout(120)
    void stoppedPartitionIsReadAgain() throws Exception {
        TopicPartition tp = partition();
        String user = "u" + UUID.randomUUID().toString().substring(0, 8);
        try (Producer<String, String> producer = producer();
                IggyTcpClient admin = IggyTcpClient.builder()
                        .host(iggy.getHost())
                        .port(iggy.getMappedPort(8090))
                        .credentials("iggy", "iggy")
                        .buildAndLogin()) {
            producer.send(new ProducerRecord<>(tp.topic(), 0, null, "before")).get();
            long id = admin.users()
                    .createUser(user, "password", UserStatus.Active, permissions(true))
                    .id();
            Properties props = consumerProps();
            props.put("iggy.username", user);
            props.put("iggy.password", "password");
            try (var consumer = new IggyKafkaConsumer<String, String>(props)) {
                consumer.assign(List.of(tp));
                assertEquals(1, consumer.poll(Duration.ofSeconds(10)).count());

                admin.users().updatePermissions(id, permissions(false));
                producer.send(new ProducerRecord<>(tp.topic(), 0, null, "after"))
                        .get();
                assertThrows(KafkaException.class, () -> consumer.poll(Duration.ofSeconds(60)));

                admin.users().updatePermissions(id, permissions(true));
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(20));
                assertEquals("after", records.iterator().next().value());
            }
        }
    }
}
