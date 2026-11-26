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
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestCommon.ES_TYPE;
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestCommon.NUM_DOCS_ITESTS;
import static org.apache.beam.sdk.io.opensearch.OpenSearchIOTestCommon.getEsIndex;

import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.TestPipelineOptions;
import org.elasticsearch.client.RestClient;

/**
 * Manipulates test data used by the {@link OpenSearchIO} integration tests.
 *
 * <p>This is independent from the tests so that for read tests it can be run separately after data
 * store creation rather than every time (which can be more fragile.)
 */
@SuppressWarnings("nullness")
public class OpenSearchIOITCommon {

  /** Pipeline options for opensearch tests. */
  public interface OpenSearchPipelineOptions extends TestPipelineOptions {

    @Description("Server name for OpenSearch server (host name/ip address)")
    @Default.String("opensearch-server-name")
    String getOpenSearchServer();

    void setOpenSearchServer(String value);

    @Description("Http port for opensearch server")
    @Default.Integer(9200)
    Integer getOpenSearchHttpPort();

    void setOpenSearchHttpPort(Integer value);
  }

  /** Enum encapsulating the mode of operation and the index. */
  enum IndexMode {
    READ(getEsIndex()),
    WRITE(getEsIndex() + System.currentTimeMillis()),
    WRITE_PARTIAL(getEsIndex() + "_partial_" + System.currentTimeMillis());

    private final String index;

    IndexMode(String index) {
      this.index = index;
    }

    public String getIndex() {
      return index;
    }
  }

  /**
   * Use this to create the index for reading before IT read tests.
   *
   * <p>To invoke this class, you can use this command line from opensearch-tests-common module
   * directory after setting the correct server IP:
   *
   * <pre>
   * mvn test-compile exec:java \
   * -Dexec.mainClass=org.apache.beam.sdk.io.opensearch.OpenSearchIOITCommon \
   * -Dexec.args="--openSearchServer=127.0.0.1 \
   * --openSearchHttpPort=9200" \
   * -Dexec.classpathScope=test
   *   </pre>
   *
   * @param args Please pass options from OpenSearchTestOptions used for connection to OpenSearch as
   *     shown above.
   */
  public static void main(String[] args) throws Exception {
    PipelineOptionsFactory.register(OpenSearchPipelineOptions.class);
    OpenSearchPipelineOptions options =
        PipelineOptionsFactory.fromArgs(args).as(OpenSearchPipelineOptions.class);
    createAndPopulateReadIndex(options);
  }

  private static void createAndPopulateReadIndex(OpenSearchPipelineOptions options)
      throws Exception {
    // automatically creates the index and insert docs
    ConnectionConfiguration connectionConfiguration =
        getConnectionConfiguration(options, IndexMode.READ);
    try (RestClient restClient = connectionConfiguration.createClient()) {
      OpenSearchIOTestUtils.insertTestDocuments(
          connectionConfiguration, NUM_DOCS_ITESTS, restClient);
    }
  }

  static ConnectionConfiguration getConnectionConfiguration(
      OpenSearchPipelineOptions options, IndexMode mode) {
    return ConnectionConfiguration.create(
        new String[] {
          "http://" + options.getOpenSearchServer() + ":" + options.getOpenSearchHttpPort()
        },
        mode.getIndex(),
        ES_TYPE);
  }
}
