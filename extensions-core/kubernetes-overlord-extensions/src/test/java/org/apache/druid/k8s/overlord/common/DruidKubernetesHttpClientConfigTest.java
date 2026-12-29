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

package org.apache.druid.k8s.overlord.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.ConfigBuilder;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.joda.time.Duration;
import org.junit.Assert;
import org.junit.Test;

public class DruidKubernetesHttpClientConfigTest
{
  private static final ObjectMapper JSON_MAPPER = new DefaultObjectMapper();

  @Test
  public void testUnsetLeavesClientConfigUnchanged() throws Exception
  {
    final DruidKubernetesHttpClientConfig httpConfig = JSON_MAPPER.readValue("{}", DruidKubernetesHttpClientConfig.class);
    Assert.assertNull(httpConfig.getConnectionTimeout());
    Assert.assertNull(httpConfig.getRequestTimeout());
    Assert.assertNull(httpConfig.getRequestRetryBackoffLimit());
    Assert.assertNull(httpConfig.getRequestRetryBackoffInterval());

    final Config config = new ConfigBuilder().build();
    config.setConnectionTimeout(1);
    config.setRequestTimeout(2);
    config.setRequestRetryBackoffLimit(3);
    config.setRequestRetryBackoffInterval(4);
    httpConfig.applyTo(config);

    Assert.assertEquals(Integer.valueOf(1), config.getConnectionTimeout());
    Assert.assertEquals(Integer.valueOf(2), config.getRequestTimeout());
    Assert.assertEquals(Integer.valueOf(3), config.getRequestRetryBackoffLimit());
    Assert.assertEquals(Integer.valueOf(4), config.getRequestRetryBackoffInterval());
  }

  @Test
  public void testConfiguredValuesAreApplied() throws Exception
  {
    final DruidKubernetesHttpClientConfig httpConfig = JSON_MAPPER.readValue(
        "{\"connectionTimeout\": \"PT5S\", \"requestTimeout\": \"PT0S\","
        + " \"requestRetryBackoffLimit\": 0, \"requestRetryBackoffInterval\": \"PT0.5S\"}",
        DruidKubernetesHttpClientConfig.class
    );
    Assert.assertEquals(Duration.standardSeconds(5), httpConfig.getConnectionTimeout());

    final Config config = new ConfigBuilder().build();
    httpConfig.applyTo(config);

    Assert.assertEquals(Integer.valueOf(5_000), config.getConnectionTimeout());
    Assert.assertEquals(Integer.valueOf(0), config.getRequestTimeout());
    Assert.assertEquals(Integer.valueOf(0), config.getRequestRetryBackoffLimit());
    Assert.assertEquals(Integer.valueOf(500), config.getRequestRetryBackoffInterval());
  }

  @Test
  public void testInvalidValuesAreRejected() throws Exception
  {
    assertRejected("{\"connectionTimeout\": \"PT-1S\"}");
    assertRejected("{\"requestTimeout\": \"P30D\"}");
    assertRejected("{\"requestRetryBackoffLimit\": -1}");
    assertRejected("{\"requestRetryBackoffInterval\": \"PT-0.1S\"}");
  }

  private static void assertRejected(String json) throws Exception
  {
    final DruidKubernetesHttpClientConfig httpConfig = JSON_MAPPER.readValue(json, DruidKubernetesHttpClientConfig.class);
    Assert.assertThrows(json, IllegalArgumentException.class, () -> httpConfig.applyTo(new ConfigBuilder().build()));
  }
}
