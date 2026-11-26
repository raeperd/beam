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

import org.apache.beam.sdk.io.opensearch.OpenSearchIOITCommon.OpenSearchPipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.TestPipeline;
import org.elasticsearch.client.RestClient;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * A test of {@link OpenSearchIO} on an independent OpenSearch v9.x instance.
 *
 * <p>This test requires a running instance of OpenSearch, and the test dataset must exist in the
 * database. See {@link OpenSearchIOITCommon} for instructions to achieve this.
 *
 * <p>You can run this test by doing the following from the beam parent module directory with the
 * correct server IP:
 *
 * <pre>
 *  ./gradlew integrationTest -p sdks/java/io/opensearch-tests/opensearch-tests-9
 *  -DintegrationTestPipelineOptions='[
 *  "--openSearchServer=1.2.3.4",
 *  "--openSearchHttpPort=9200"]'
 *  --tests org.apache.beam.sdk.io.opensearch.OpenSearchIOIT
 *  -DintegrationTestRunner=direct
 * </pre>
 *
 * <p>It is likely that you will need to configure <code>thread_pool.write.queue_size: 250</code>
 * (or higher) in the backend OpenSearch server for this test to run.
 */
@RunWith(JUnit4.class)
public class OpenSearchIOIT {
  private static RestClient restClient;
  private static OpenSearchPipelineOptions options;
  private static ConnectionConfiguration readConnectionConfiguration;
  private static ConnectionConfiguration writeConnectionConfiguration;
  private static ConnectionConfiguration updateConnectionConfiguration;
  private static OpenSearchIOTestCommon openSearchIOTestCommon;

  @Rule public TestPipeline pipeline = TestPipeline.create();

  @BeforeClass
  public static void beforeClass() throws Exception {
    PipelineOptionsFactory.register(OpenSearchPipelineOptions.class);
    options = TestPipeline.testingPipelineOptions().as(OpenSearchPipelineOptions.class);
    readConnectionConfiguration =
        OpenSearchIOITCommon.getConnectionConfiguration(
            options, OpenSearchIOITCommon.IndexMode.READ);
    writeConnectionConfiguration =
        OpenSearchIOITCommon.getConnectionConfiguration(
            options, OpenSearchIOITCommon.IndexMode.WRITE);
    updateConnectionConfiguration =
        OpenSearchIOITCommon.getConnectionConfiguration(
            options, OpenSearchIOITCommon.IndexMode.WRITE_PARTIAL);
    restClient = readConnectionConfiguration.createClient();
    openSearchIOTestCommon =
        new OpenSearchIOTestCommon(readConnectionConfiguration, restClient, true);
  }

  @AfterClass
  public static void afterClass() throws Exception {
    OpenSearchIOTestUtils.deleteIndex(writeConnectionConfiguration, restClient);
    OpenSearchIOTestUtils.deleteIndex(updateConnectionConfiguration, restClient);
    restClient.close();
  }

  @Test
  public void testSplitsVolume() throws Exception {
    openSearchIOTestCommon.testSplit(10_000);
  }

  @Test
  public void testReadVolume() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testRead();
  }

  @Test
  public void testReadPITVolume() throws Exception {
    openSearchIOTestCommon.setPipeline(pipeline);
    openSearchIOTestCommon.testReadPIT();
  }

  @Test
  public void testWriteVolume() throws Exception {
    // cannot share openSearchIOTestCommon because tests run in parallel.
    OpenSearchIOTestCommon openSearchIOTestCommonWrite =
        new OpenSearchIOTestCommon(writeConnectionConfiguration, restClient, true);
    openSearchIOTestCommonWrite.setPipeline(pipeline);
    openSearchIOTestCommonWrite.testWrite();
  }

  @Test
  public void testWriteVolumeStateful() throws Exception {
    // cannot share openSearchIOTestCommon because tests run in parallel.
    OpenSearchIOTestCommon openSearchIOTestCommonWrite =
        new OpenSearchIOTestCommon(writeConnectionConfiguration, restClient, true);
    openSearchIOTestCommonWrite.setPipeline(pipeline);
    openSearchIOTestCommonWrite.testWriteStateful();
  }

  @Test
  public void testSizesVolume() throws Exception {
    openSearchIOTestCommon.testSizes();
  }

  /**
   * This test verifies volume loading of OpenSearch using explicit document IDs and routed to an
   * index named the same as the scientist, and type which is based on the modulo 2 of the scientist
   * name. The goal of this IT is to help observe and verify that the overhead of adding the
   * functions to parse the document and extract the ID is acceptable.
   */
  @Test
  public void testWriteWithFullAddressingVolume() throws Exception {
    // cannot share openSearchIOTestCommon because tests run in parallel.
    OpenSearchIOTestCommon openSearchIOTestCommonWrite =
        new OpenSearchIOTestCommon(writeConnectionConfiguration, restClient, true);
    openSearchIOTestCommonWrite.setPipeline(pipeline);
    openSearchIOTestCommonWrite.testWriteWithFullAddressing();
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

  /**
   * This test verifies volume partial updates of OpenSearch. The test dataset index is cloned and
   * then a new field is added to each document using a partial update. The test then asserts the
   * updates were applied.
   */
  @Test
  public void testWritePartialUpdate() throws Exception {
    OpenSearchIOTestUtils.copyIndex(
        restClient,
        readConnectionConfiguration.getIndex(),
        updateConnectionConfiguration.getIndex());
    // cannot share openSearchIOTestCommon because tests run in parallel.
    OpenSearchIOTestCommon openSearchIOTestCommonUpdate =
        new OpenSearchIOTestCommon(updateConnectionConfiguration, restClient, true);
    openSearchIOTestCommonUpdate.setPipeline(pipeline);
    openSearchIOTestCommonUpdate.testWritePartialUpdate();
  }

  /**
   * This test verifies volume deletes of OpenSearch. The test dataset index is cloned and then
   * around half of the documents are deleted and the other half is partially updated using bulk
   * delete request. The test then asserts the documents were deleted successfully.
   */
  @Test
  public void testWriteWithIsDeletedFnWithPartialUpdates() throws Exception {
    OpenSearchIOTestUtils.copyIndex(
        restClient,
        readConnectionConfiguration.getIndex(),
        updateConnectionConfiguration.getIndex());
    OpenSearchIOTestCommon openSearchIOTestCommonDeleteFn =
        new OpenSearchIOTestCommon(updateConnectionConfiguration, restClient, true);
    openSearchIOTestCommonDeleteFn.setPipeline(pipeline);
    openSearchIOTestCommonDeleteFn.testWriteWithIsDeletedFnWithPartialUpdates();
  }

  /**
   * This test verifies volume deletes of OpenSearch. The test dataset index is cloned and then
   * around half of the documents are deleted using bulk delete request. The test then asserts the
   * documents were deleted successfully.
   */
  @Test
  public void testWriteWithIsDeletedFnWithoutPartialUpdate() throws Exception {
    OpenSearchIOTestUtils.copyIndex(
        restClient,
        readConnectionConfiguration.getIndex(),
        updateConnectionConfiguration.getIndex());
    OpenSearchIOTestCommon openSearchIOTestCommonDeleteFn =
        new OpenSearchIOTestCommon(updateConnectionConfiguration, restClient, true);
    openSearchIOTestCommonDeleteFn.setPipeline(pipeline);
    openSearchIOTestCommonDeleteFn.testWriteWithIsDeletedFnWithoutPartialUpdate();
  }
}
