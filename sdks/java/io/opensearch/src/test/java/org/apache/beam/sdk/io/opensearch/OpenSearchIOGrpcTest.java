/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.io.opensearch;

import static org.apache.beam.sdk.io.opensearch.OpenSearchIO.ConnectionConfiguration;
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestCommon.getEsIndex;
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestUtils.OPENSEARCH_GRPC_PORT;
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestUtils.createConnectionConfig;
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestUtils.createTestContainer;
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestUtils.deleteIndex;
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestUtils.setDefaultTemplate;

import java.io.IOException;
import java.io.Serializable;
import org.apache.beam.sdk.testing.TestPipeline;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.opensearch.client.RestClient;
import org.testcontainers.containers.GenericContainer;

/**
 * Runs the write tests of {@link OpenSearchIOTest} with bulk requests sent over the gRPC transport.
 */
public class OpenSearchIOGrpcTest implements Serializable {

  private OpenSearchIOTestCommon openSearchIOTestCommon;
  private ConnectionConfiguration connectionConfiguration;
  private static GenericContainer<?> container;
  private static RestClient client;

  @BeforeClass
  public static void beforeClass() throws IOException {
    // Create the opensearch container.
    container =
        createTestContainer(OpenSearchIOTest.OPENSEARCH_3_IMAGE_TAG)
            .withEnv("aux.transport.types", "transport-grpc")
            .withEnv("aux.transport.transport-grpc.port", String.valueOf(OPENSEARCH_GRPC_PORT));
    container.addExposedPort(OPENSEARCH_GRPC_PORT);

    // Start the container. This step might take some time...
    container.start();
    client = OpenSearchIOTestUtils.clientFromContainer(container, true);
    setDefaultTemplate(client);
  }

  @AfterClass
  public static void afterClass() throws IOException {
    client.close();
    container.stop();
  }

  @Before
  public void setup() throws IOException {
    if (connectionConfiguration == null) {
      connectionConfiguration = createConnectionConfig(client);
      openSearchIOTestCommon = new OpenSearchIOTestCommon(connectionConfiguration, client, false);
      openSearchIOTestCommon.setGrpcTarget(
          container.getHost() + ":" + container.getMappedPort(OPENSEARCH_GRPC_PORT));

      deleteIndex(client, getEsIndex());
    }
  }

  @Rule public TestPipeline pipeline = TestPipeline.create();

  @Test
  public void testWrite() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWrite();
  }

  @Rule public ExpectedException expectedException = ExpectedException.none();

  @Test
  public void testWriteWithErrors() throws Exception {
    openSearchIOTestCommon.setExpectedException(expectedException);
    openSearchIOTestCommon.testWriteWithErrors();
  }

  @Test
  public void testWriteWithErrorsReturned() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWithErrorsReturned();
  }

  @Test
  public void testWriteWithErrorsReturnedAllowedErrors() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWithErrorsReturnedAllowedErrors();
  }

  @Test
  public void testWriteWithMaxBatchSize() throws Exception {
    openSearchIOTestCommon.testWriteWithMaxBatchSize();
  }

  @Test
  public void testWriteWithMaxBatchSizeBytes() throws Exception {
    openSearchIOTestCommon.testWriteWithMaxBatchSizeBytes();
  }

  @Test
  public void testWriteWithIdFn() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWithIdFn();
  }

  @Test
  public void testWriteWithIndexFn() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWithIndexFn();
  }

  @Test
  public void testWriteFullAddressing() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWithFullAddressing();
  }

  @Test
  public void testWritePartialUpdate() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWritePartialUpdate();
  }

  @Test
  public void testWriteAppendOnly() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteAppendOnly();
  }

  @Test(expected = Exception.class)
  public void testWriteAppendOnlyDeleteNotAllowed() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteAppendOnlyDeleteNotAllowed();
  }

  @Test
  public void testWriteWithAllowableErrors() throws Exception {
    openSearchIOTestCommon.testWriteWithAllowedErrors();
  }

  @Test
  public void testWriteWithRouting() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWithRouting();
  }

  @Test
  public void testWriteScriptedUpsert() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteScriptedUpsert();
  }

  @Test
  public void testWriteWithDocVersion() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWithDocVersion();
  }

  @Test
  public void testMaxParallelRequestsPerWindow() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testMaxParallelRequestsPerWindow();
  }

  @Test
  public void testWriteWithIsDeleteFn() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWithIsDeletedFnWithPartialUpdates();
    openSearchIOTestCommon.testWriteWithIsDeletedFnWithoutPartialUpdate();
  }

  @Test
  public void testPDone() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testPipelineDone();
  }

  @Test
  public void testWriteWindowPreservation() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWindowPreservation();
  }
}
