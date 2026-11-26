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
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestUtils.createConnectionConfig;
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestUtils.createIndex;
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestUtils.createTestContainer;
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestUtils.deleteIndex;
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestUtils.setDefaultTemplate;

import java.io.IOException;
import java.io.Serializable;
import java.net.URL;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import org.apache.beam.sdk.testing.TestPipeline;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.AfterParam;
import org.junit.runners.Parameterized.BeforeParam;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;
import org.opensearch.client.RestClient;
import org.testcontainers.containers.GenericContainer;

/** Tests for {@link OpenSearchIO}, run once for each OpenSearch image in {@link #imageTags}. */
@RunWith(Parameterized.class)
public class OpenSearchIOTest implements Serializable {

  private OpenSearchIOTestCommon openSearchIOTestCommon;
  private ConnectionConfiguration connectionConfiguration;
  private static GenericContainer<?> container;
  private static RestClient client;
  static final String OPENSEARCH_3_IMAGE_TAG = "3.10.1";

  @Parameters(name = "{0}")
  public static Iterable<String> imageTags() {
    return Arrays.asList("2.19.8", OPENSEARCH_3_IMAGE_TAG);
  }

  @Parameter public String imageTag;

  @BeforeParam
  public static void beforeParam(String imageTag) throws IOException {
    // Create the opensearch container.
    container = createTestContainer(imageTag);

    // Start the container. This step might take some time...
    container.start();
    client = OpenSearchIOTestUtils.clientFromContainer(container, true);
    setDefaultTemplate(client);
  }

  @AfterParam
  public static void afterParam() throws IOException {
    client.close();
    container.stop();
  }

  @Before
  public void setup() throws IOException {
    if (connectionConfiguration == null) {
      connectionConfiguration = createConnectionConfig(client);
      openSearchIOTestCommon = new OpenSearchIOTestCommon(connectionConfiguration, client, false);

      deleteIndex(client, getEsIndex());
    }
  }

  @Rule public TestPipeline pipeline = TestPipeline.create();

  @Test
  public void testSizes() throws Exception {
    // need to create the index using the helper method (not create it at first insertion)
    // for the indexSettings() to be run
    createIndex(openSearchIOTestCommon.restClient, getEsIndex());
    openSearchIOTestCommon.testSizes();
  }

  @Test
  public void testSizesWithAlias() throws Exception {
    // need to create the index using the helper method (not create it at first insertion)
    // for the indexSettings() to be run
    createIndex(openSearchIOTestCommon.restClient, getEsIndex(), true);
    openSearchIOTestCommon.testSizes();
  }

  @Test
  public void testRead() throws Exception {
    // need to create the index using the helper method (not create it at first insertion)
    // for the indexSettings() to be run
    createIndex(openSearchIOTestCommon.restClient, getEsIndex());
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testRead();
  }

  @Test
  public void testReadPIT() throws Exception {
    // need to create the index using the helper method (not create it at first insertion)
    // for the indexSettings() to be run
    createIndex(openSearchIOTestCommon.restClient, getEsIndex());
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testReadPIT();
  }

  @Test
  public void testReadWithQueryString() throws Exception {
    // need to create the index using the helper method (not create it at first insertion)
    // for the indexSettings() to be run
    createIndex(openSearchIOTestCommon.restClient, getEsIndex());
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testReadWithQueryString();
  }

  @Test
  public void testReadWithQueryStringAndPIT() throws Exception {
    // need to create the index using the helper method (not create it at first insertion)
    // for the indexSettings() to be run
    createIndex(openSearchIOTestCommon.restClient, getEsIndex());
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testReadWithQueryAndPIT();
  }

  @Test
  public void testReadWithQueryValueProvider() throws Exception {
    // need to create the index using the helper method (not create it at first insertion)
    // for the indexSettings() to be run
    createIndex(openSearchIOTestCommon.restClient, getEsIndex());
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testReadWithQueryValueProvider();
  }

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
  public void testSplit() throws Exception {
    // need to create the index using the helper method (not create it at first insertion)
    // for the indexSettings() to be run
    createIndex(openSearchIOTestCommon.restClient, getEsIndex());
    openSearchIOTestCommon.testSplit(2_000);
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
  public void testReadWithMetadata() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testReadWithMetadata();
  }

  @Test
  public void testDefaultRetryPredicate() throws IOException {
    openSearchIOTestCommon.testDefaultRetryPredicate(client);
  }

  @Test
  public void testWriteRetry() throws Throwable {
    openSearchIOTestCommon.setExpectedException(expectedException);
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteRetry();
  }

  @Test
  public void testWriteRetryValidRequest() throws Throwable {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteRetryValidRequest();
  }

  @Test
  public void testWriteWithIsDeleteFn() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWithIsDeletedFnWithPartialUpdates();
    openSearchIOTestCommon.testWriteWithIsDeletedFnWithoutPartialUpdate();
  }

  @Test
  public void testDocToBulkAndBulkIO() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testDocToBulkAndBulkIO();
  }

  @Test
  public void testDocumentCoder() throws Exception {
    openSearchIOTestCommon.testDocumentCoder();
  }

  @Test
  public void testPDone() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testPipelineDone();
  }

  @Test
  public void testValidSSLAndUsernameConfiguration() throws Exception {
    URL fileUrl = getClass().getClassLoader().getResource("clientkeystore");
    Path filePath = Paths.get(fileUrl.toURI());
    openSearchIOTestCommon.testValidSSLAndUsernameConfiguration(
        filePath.toAbsolutePath().toString());
  }

  @Test
  public void testWriteWindowPreservation() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWindowPreservation();
  }

  @Test
  public void testWriteWithClientResponseException() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWithClientResponseException();
  }

  @Test
  public void testWriteWithClientResponseExceptionIsRetried() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testWriteWithClientResponseExceptionIsRetried();
  }
}
