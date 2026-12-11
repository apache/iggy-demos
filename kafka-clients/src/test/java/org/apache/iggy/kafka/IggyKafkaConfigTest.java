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

import org.apache.iggy.kafka.IggyKafkaConfig.Server;
import org.apache.kafka.common.config.ConfigException;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IggyKafkaConfigTest {

    @Test
    void booleansMustBeTrueOrFalse() {
        IggyKafkaConfig config =
                new IggyKafkaConfig(Map.of("upper", "TRUE", "padded", " false ", "typo", "ture", "typed", true));
        assertTrue(config.bool("upper", false));
        assertFalse(config.bool("padded", true));
        assertTrue(config.bool("typed", false));
        assertTrue(config.bool("missing", true));
        assertThrows(ConfigException.class, () -> config.bool("typo", true));
    }

    @Test
    void everyBootstrapServerIsKept() {
        var servers = List.of(new Server("a", 1), new Server("b", 8090), new Server("c", 3));
        assertEquals(servers, new IggyKafkaConfig(Map.of("bootstrap.servers", " a:1, b ,,c:3")).servers());
        assertEquals(servers, new IggyKafkaConfig(Map.of("bootstrap.servers", List.of("a:1", "b", "c:3"))).servers());
        assertThrows(ConfigException.class, () -> new IggyKafkaConfig(Map.of("bootstrap.servers", " , ")).servers());
        assertThrows(
                ConfigException.class, () -> new IggyKafkaConfig(Map.of("bootstrap.servers", "a:1,b:x")).servers());
    }

    @Test
    void mistypedBootstrapServersAreRefused() {
        for (String servers : List.of(":8090,b:8090", "a:0,b:8090", "a:65536", "a:-1", "a:")) {
            IggyKafkaConfig config = new IggyKafkaConfig(Map.of("bootstrap.servers", servers));
            assertThrows(ConfigException.class, config::servers, servers);
        }
    }
}
