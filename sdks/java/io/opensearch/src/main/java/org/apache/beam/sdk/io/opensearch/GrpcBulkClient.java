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

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkArgument;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.beam.sdk.io.opensearch.OpenSearchIO.Document;
import org.apache.beam.sdk.io.opensearch.protobufs.BulkRequest;
import org.apache.beam.sdk.io.opensearch.protobufs.BulkRequestBody;
import org.apache.beam.sdk.io.opensearch.protobufs.BulkResponse;
import org.apache.beam.sdk.io.opensearch.protobufs.DeleteOperation;
import org.apache.beam.sdk.io.opensearch.protobufs.DocumentServiceGrpc;
import org.apache.beam.sdk.io.opensearch.protobufs.ErrorCause;
import org.apache.beam.sdk.io.opensearch.protobufs.IndexOperation;
import org.apache.beam.sdk.io.opensearch.protobufs.InlineScript;
import org.apache.beam.sdk.io.opensearch.protobufs.Item;
import org.apache.beam.sdk.io.opensearch.protobufs.NullValue;
import org.apache.beam.sdk.io.opensearch.protobufs.ObjectMap;
import org.apache.beam.sdk.io.opensearch.protobufs.OperationContainer;
import org.apache.beam.sdk.io.opensearch.protobufs.ResponseItem;
import org.apache.beam.sdk.io.opensearch.protobufs.Script;
import org.apache.beam.sdk.io.opensearch.protobufs.UpdateAction;
import org.apache.beam.sdk.io.opensearch.protobufs.UpdateOperation;
import org.apache.beam.sdk.io.opensearch.protobufs.VersionType;
import org.apache.beam.sdk.io.opensearch.protobufs.WriteOperation;
import org.apache.http.HttpEntity;
import org.apache.http.entity.ContentType;
import org.apache.http.nio.entity.NStringEntity;

/**
 * Sends bulk requests to the OpenSearch gRPC transport.
 *
 * <p>The channel is plaintext and sends no credentials.
 */
class GrpcBulkClient implements Closeable {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final ManagedChannel channel;
  private final DocumentServiceGrpc.DocumentServiceBlockingStub stub;

  GrpcBulkClient(String target) {
    channel = ManagedChannelBuilder.forTarget(target).usePlaintext().build();
    stub = DocumentServiceGrpc.newBlockingStub(channel);
  }

  /**
   * Sends the documents in one Bulk call.
   *
   * <p>The response is returned as the JSON the REST bulk API would send. That keeps one code path
   * for {@link OpenSearchIO.RetryConfiguration.RetryPredicate}, which users implement against an
   * {@link HttpEntity}, and for the write report.
   *
   * @param index the index for documents that do not name one, or the empty string
   */
  HttpEntity bulk(List<Document> documents, String index) throws IOException {
    BulkRequest.Builder request = BulkRequest.newBuilder();
    if (!index.isEmpty()) {
      request.setIndex(index);
    }
    for (Document document : documents) {
      request.addBulkRequestBody(toRequestBody(checkStateNotNull(document.getBulkDirective())));
    }
    BulkResponse response;
    try {
      response = stub.bulk(request.build());
    } catch (StatusRuntimeException e) {
      throw new IOException(e);
    }
    return new NStringEntity(toRestJson(response).toString(), ContentType.APPLICATION_JSON);
  }

  /**
   * Converts one entry built by {@link OpenSearchIO.DocToBulk}: an action line such as {@code {
   * "index" : {"_id" : "1"} }}, then a line with the document or the update body, except for a
   * delete.
   */
  static BulkRequestBody toRequestBody(String bulkDirective) throws IOException {
    int endOfAction = bulkDirective.indexOf('\n');
    Map.Entry<String, JsonNode> action =
        MAPPER.readTree(bulkDirective.substring(0, endOfAction)).fields().next();
    JsonNode metadata = action.getValue();
    String payload = bulkDirective.substring(endOfAction + 1).trim();

    BulkRequestBody.Builder body = BulkRequestBody.newBuilder();
    OperationContainer.Builder operation = OperationContainer.newBuilder();
    switch (action.getKey()) {
      case "index":
        operation.setIndex((IndexOperation) toOperation(IndexOperation.newBuilder(), metadata));
        body.setObject(ByteString.copyFromUtf8(payload));
        break;
      case "create":
        operation.setCreate((WriteOperation) toOperation(WriteOperation.newBuilder(), metadata));
        body.setObject(ByteString.copyFromUtf8(payload));
        break;
      case "update":
        operation.setUpdate((UpdateOperation) toOperation(UpdateOperation.newBuilder(), metadata));
        body.setUpdateAction(toUpdateAction(MAPPER.readTree(payload)));
        break;
      case "delete":
        // DocToBulk writes retry_on_conflict on every action when it does partial updates. REST
        // ignores it on a delete, and the gRPC delete operation has no such field.
        ((ObjectNode) metadata).remove("retry_on_conflict");
        operation.setDelete((DeleteOperation) toOperation(DeleteOperation.newBuilder(), metadata));
        break;
      default:
        throw new IllegalArgumentException("Unknown bulk action " + action.getKey());
    }
    return body.setOperationContainer(operation).build();
  }

  /**
   * Copies the action metadata into the operation message. The protobuf fields have the REST names,
   * with {@code x_} for a leading underscore: {@code _id} is {@code x_id}.
   */
  private static Message toOperation(Message.Builder operation, JsonNode metadata) {
    metadata
        .fields()
        .forEachRemaining(
            entry -> {
              String name = entry.getKey();
              FieldDescriptor field =
                  operation
                      .getDescriptorForType()
                      .findFieldByName(name.startsWith("_") ? "x" + name : name);
              checkArgument(
                  field != null,
                  "The gRPC bulk API does not support %s in %s",
                  name,
                  operation.getDescriptorForType().getName());
              JsonNode value = entry.getValue();
              switch (field.getJavaType()) {
                case INT:
                  operation.setField(field, value.asInt());
                  break;
                case LONG:
                  operation.setField(field, value.asLong());
                  break;
                case ENUM:
                  operation.setField(field, toVersionType(value.asText()).getValueDescriptor());
                  break;
                default:
                  operation.setField(field, value.asText());
              }
            });
    return operation.build();
  }

  private static VersionType toVersionType(String versionType) {
    switch (versionType) {
      case "internal":
        return VersionType.VERSION_TYPE_INTERNAL;
      case "external_gte":
        return VersionType.VERSION_TYPE_EXTERNAL_GTE;
      default:
        // "external" and its alias "external_gt"
        return VersionType.VERSION_TYPE_EXTERNAL;
    }
  }

  /**
   * Converts the two update bodies {@link OpenSearchIO.DocToBulk} writes: a partial document with
   * {@code doc_as_upsert}, or a scripted upsert.
   */
  private static UpdateAction toUpdateAction(JsonNode update) {
    if (update.has("doc")) {
      return UpdateAction.newBuilder()
          .setDoc(ByteString.copyFromUtf8(update.get("doc").toString()))
          .setDocAsUpsert(true)
          .build();
    }
    JsonNode script = update.get("script");
    return UpdateAction.newBuilder()
        .setScript(
            Script.newBuilder()
                .setInline(
                    InlineScript.newBuilder()
                        .setSource(script.get("source").asText())
                        .setParams(toObjectMap(script.get("params")))))
        .setUpsert(ByteString.copyFromUtf8(update.get("upsert").toString()))
        .setScriptedUpsert(true)
        .build();
  }

  private static ObjectMap toObjectMap(JsonNode object) {
    ObjectMap.Builder map = ObjectMap.newBuilder();
    object
        .fields()
        .forEachRemaining(field -> map.putFields(field.getKey(), toValue(field.getValue())));
    return map.build();
  }

  private static ObjectMap.Value toValue(JsonNode node) {
    ObjectMap.Value.Builder value = ObjectMap.Value.newBuilder();
    switch (node.getNodeType()) {
      case OBJECT:
        return value.setObjectMap(toObjectMap(node)).build();
      case ARRAY:
        ObjectMap.ListValue.Builder list = ObjectMap.ListValue.newBuilder();
        node.forEach(element -> list.addValue(toValue(element)));
        return value.setListValue(list).build();
      case STRING:
        return value.setString(node.asText()).build();
      case BOOLEAN:
        return value.setBool(node.asBoolean()).build();
      case NUMBER:
        return node.isIntegralNumber()
            ? value.setInt64(node.asLong()).build()
            : value.setDouble(node.asDouble()).build();
      default:
        return value.setNullValue(NullValue.NULL_VALUE_NULL).build();
    }
  }

  private static ObjectNode toRestJson(BulkResponse response) {
    ObjectNode json = MAPPER.createObjectNode();
    json.put("took", response.getTook());
    json.put("errors", response.getErrors());
    ArrayNode items = json.putArray("items");
    for (Item item : response.getItemsList()) {
      // The case of the oneof is the REST action name: index, create, update or delete.
      ResponseItem result =
          (ResponseItem)
              item.getField(Item.getDescriptor().findFieldByNumber(item.getItemCase().getNumber()));
      ObjectNode restItem =
          items.addObject().putObject(item.getItemCase().name().toLowerCase(Locale.ROOT));
      restItem.put("_index", result.getXIndex());
      restItem.put("_id", result.getXId());
      restItem.put("status", toHttpStatus(result.getStatus()));
      if (result.hasResult()) {
        restItem.put("result", result.getResult());
      }
      if (result.hasError()) {
        restItem.set("error", toRestJson(result.getError()));
      }
    }
    return json;
  }

  private static ObjectNode toRestJson(ErrorCause error) {
    ObjectNode json = MAPPER.createObjectNode();
    json.put("type", error.getType());
    json.put("reason", error.getReason());
    if (error.hasCausedBy()) {
      json.set("caused_by", toRestJson(error.getCausedBy()));
    }
    return json;
  }

  /** The gRPC transport reports the status of each item as a gRPC status code. */
  private static int toHttpStatus(int grpcStatus) {
    switch (Status.fromCodeValue(grpcStatus).getCode()) {
      case OK:
        return 200;
      case INVALID_ARGUMENT:
      case OUT_OF_RANGE:
        return 400;
      case NOT_FOUND:
        return 404;
      case ALREADY_EXISTS:
      case ABORTED:
        return 409;
      case RESOURCE_EXHAUSTED:
        return 429;
      case UNAVAILABLE:
        return 503;
      default:
        return 500;
    }
  }

  @Override
  public void close() {
    channel.shutdownNow();
  }
}
