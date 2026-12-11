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

import org.apache.kafka.common.config.ConfigException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Translates Kafka client properties into the settings needed to talk to Iggy.
 *
 * <p>Standard Kafka keys are honoured where Iggy has an equivalent. Iggy-only settings use the
 * {@code iggy.} prefix so they can sit in the same property file as the Kafka ones.
 */
final class IggyKafkaConfig {

    static final String STREAM = "iggy.stream";
    static final String USERNAME = "iggy.username";
    static final String PASSWORD = "iggy.password";
    static final String AUTO_CREATE_TOPICS = "iggy.auto.create.topics";
    static final String DEFAULT_PARTITIONS = "iggy.default.partitions";

    private final Map<String, Object> values;

    IggyKafkaConfig(Map<String, ?> configs) {
        this.values = new HashMap<>(configs);
    }

    static Map<String, Object> toMap(Properties properties) {
        Map<String, Object> map = new HashMap<>();
        for (String name : properties.stringPropertyNames()) {
            map.put(name, properties.getProperty(name));
        }
        // Non-string values put directly into the Properties (e.g. Serializer instances).
        properties.forEach((k, v) -> map.putIfAbsent(String.valueOf(k), v));
        return map;
    }

    Map<String, Object> originals() {
        return new HashMap<>(values);
    }

    Object raw(String key) {
        return values.get(key);
    }

    String string(String key, String defaultValue) {
        Object value = values.get(key);
        return value == null ? defaultValue : value.toString().trim();
    }

    long longValue(String key, long defaultValue) {
        Object value = values.get(key);
        if (value == null) {
            return defaultValue;
        }
        if (value instanceof Number n) {
            return n.longValue();
        }
        try {
            return Long.parseLong(value.toString().trim());
        } catch (NumberFormatException e) {
            throw new ConfigException(key, value, "expected a number");
        }
    }

    int intValue(String key, int defaultValue) {
        return Math.toIntExact(longValue(key, defaultValue));
    }

    boolean bool(String key, boolean defaultValue) {
        Object value = values.get(key);
        if (value == null) {
            return defaultValue;
        }
        if (value instanceof Boolean b) {
            return b;
        }
        String text = value.toString().trim();
        if (text.equalsIgnoreCase("true")) {
            return true;
        }
        if (text.equalsIgnoreCase("false")) {
            return false;
        }
        throw new ConfigException(key, value, "expected true or false");
    }

    /** One {@code bootstrap.servers} entry. */
    record Server(String host, int port) {
        @Override
        public String toString() {
            return host + ":" + port;
        }
    }

    /** Every {@code bootstrap.servers} entry, in the order given. A missing port means 8090. */
    List<Server> servers() {
        Object value = values.get("bootstrap.servers");
        if (value == null) {
            throw new ConfigException("Missing required configuration \"bootstrap.servers\"");
        }
        List<String> entries = new ArrayList<>();
        if (value instanceof Iterable<?> it) {
            it.forEach(e -> entries.add(String.valueOf(e)));
        } else {
            entries.addAll(Arrays.asList(value.toString().split(",")));
        }
        List<Server> servers = new ArrayList<>();
        for (String entry : entries) {
            entry = entry.trim();
            if (entry.isEmpty()) {
                continue;
            }
            int colon = entry.lastIndexOf(':');
            if (colon < 0) {
                servers.add(new Server(entry, 8090));
                continue;
            }
            if (colon == 0) {
                throw new ConfigException("bootstrap.servers", value, entry + " has no host");
            }
            int port;
            try {
                port = Integer.parseInt(entry.substring(colon + 1));
            } catch (NumberFormatException e) {
                throw new ConfigException("bootstrap.servers", value, "the port of " + entry + " is not a number");
            }
            if (port < 1 || port > 65_535) {
                throw new ConfigException(
                        "bootstrap.servers", value, "the port of " + entry + " is not between 1 and 65535");
            }
            servers.add(new Server(entry.substring(0, colon), port));
        }
        if (servers.isEmpty()) {
            throw new ConfigException("bootstrap.servers", value, "must name at least one server");
        }
        return servers;
    }

    static UnsupportedOperationException unsupported(String feature) {
        return new UnsupportedOperationException("Not supported by the Iggy Kafka clients: " + feature);
    }

    String stream() {
        return string(STREAM, "kafka");
    }

    boolean autoCreateTopics() {
        return bool(AUTO_CREATE_TOPICS, true);
    }

    long defaultPartitions() {
        return longValue(DEFAULT_PARTITIONS, 1);
    }
}
