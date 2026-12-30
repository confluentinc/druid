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

package org.apache.druid.indexing.kafka.test;

import com.google.common.collect.ImmutableMap;
import org.apache.druid.indexing.kafka.KafkaConsumerConfigs;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.testcontainers.kafka.KafkaContainer;

import java.io.Closeable;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

public class TestBroker implements Closeable
{
  private static final Random RANDOM = ThreadLocalRandom.current();
  private static final String KAFKA_IMAGE = "apache/kafka:4.3.2";
  private static final int KAFKA_PORT = 9092;
  private final Map<String, Object> brokerProps;

  private volatile KafkaContainer server;

  public TestBroker(Map<String, Object> brokerProps)
  {
    this.brokerProps = brokerProps == null ? ImmutableMap.of() : brokerProps;
  }

  public void start()
  {
    server = new KafkaContainer(KAFKA_IMAGE);
    for (Map.Entry<String, Object> entry : brokerProps.entrySet()) {
      server.withEnv(
          "KAFKA_" + StringUtils.toUpperCase(entry.getKey()).replace('.', '_'),
          String.valueOf(entry.getValue())
      );
    }
    server.start();
  }

  public int getPort()
  {
    return server.getMappedPort(KAFKA_PORT);
  }

  public String getBootstrapServers()
  {
    return server.getBootstrapServers();
  }

  public KafkaProducer<byte[], byte[]> newProducer()
  {
    return new KafkaProducer<>(producerProperties());
  }

  public Admin newAdminClient()
  {
    return Admin.create(adminClientProperties());
  }

  Map<String, Object> adminClientProperties()
  {
    final Map<String, Object> props = new HashMap<>();
    commonClientProperties(props);
    return props;
  }

  public Map<String, Object> producerProperties()
  {
    final Map<String, Object> props = new HashMap<>();
    commonClientProperties(props);
    props.put("key.serializer", ByteArraySerializer.class.getName());
    props.put("value.serializer", ByteArraySerializer.class.getName());
    props.put("acks", "all");
    props.put("enable.idempotence", "true");
    props.put("transactional.id", String.valueOf(RANDOM.nextInt()));
    return props;
  }

  void commonClientProperties(Map<String, Object> props)
  {
    props.put("bootstrap.servers", getBootstrapServers());
  }

  public Map<String, Object> consumerProperties()
  {
    final Map<String, Object> props = KafkaConsumerConfigs.getConsumerProperties();
    props.put("bootstrap.servers", getBootstrapServers());
    return props;
  }

  @Override
  public void close()
  {
    if (server != null) {
      server.stop();
    }
  }
}
