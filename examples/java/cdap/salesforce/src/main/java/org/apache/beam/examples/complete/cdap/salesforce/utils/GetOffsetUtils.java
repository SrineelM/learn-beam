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
package org.apache.beam.examples.complete.cdap.salesforce.utils;

import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;

import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.google.gson.internal.LinkedTreeMap;
import io.cdap.plugin.salesforce.plugin.source.streaming.SalesforceStreamingSource;
import java.util.HashMap;
import org.apache.beam.sdk.io.cdap.Plugin;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Supplies a serializable offset-extraction function for streaming CDAP Salesforce events.
 * Beginners learn how CdapIO tracks streaming offsets (replayId) using a Beam SerializableFunction.
 *
 * Apache Beam concepts used in this file:
 * 1. SerializableFunction<InputT, OutputT>:
 *    A Java function that implements Serializable so Beam can ship it across distributed workers.
 * 2. Streaming Offset Tracking:
 *    Returning a monotonically increasing Long (event.replayId) lets CdapIO checkpoint and resume reads.
 */
/**
 * Class for getting a {@link SerializableFunction} that defines how to get record offset for
 * different CDAP {@link Plugin} classes.
 */
public class GetOffsetUtils {

  private static final Logger LOG = LoggerFactory.getLogger(GetOffsetUtils.class);
  private static final Gson GSON = new Gson();

  // JSON path event.replayId holds Salesforce's monotonically increasing streaming event offset.
  private static final String SALESFORCE_EVENT = "event";
  private static final String SALESFORCE_REPLAY_ID = "replayId";

  /*
   * Returns a SerializableFunction<String, Long> that extracts the record offset for the given
   * CDAP streaming plugin class (currently supports SalesforceStreamingSource).
   */
  /**
   * Function for getting offset for given streaming Cdap {@link
   * io.cdap.cdap.api.annotation.Plugin}.
   */
  public static SerializableFunction<String, Long> getOffsetFnForCdapPlugin(Class<?> pluginClass) {
    // Dispatch to the plugin-specific offset extractor; SerializableFunction allows Beam to ship
    // the lambda to distributed workers.
    if (SalesforceStreamingSource.class.equals(pluginClass)) {
      return getOffsetFnForSalesforce();
    }
    throw new UnsupportedOperationException(
        String.format("Given plugin class '%s' is not supported!", pluginClass.getName()));
  }

  /*
   * Parses a Salesforce streaming JSON payload (e.g., {"event":{"replayId":42}}) and returns
   * the replayId as a Long offset, falling back to 0L if missing or unparseable.
   */
  /**
   * Function for getting offset for Salesforce record that has {@link #SALESFORCE_REPLAY_ID} field.
   */
  @SuppressWarnings({"rawtypes"})
  private static SerializableFunction<String, Long> getOffsetFnForSalesforce() {
    return input -> {
      if (input != null) {
        try {
          // Parse the raw JSON event string and navigate into event.replayId for the Long offset.
          HashMap<String, Object> json =
              GSON.fromJson(input, new TypeToken<HashMap<String, Object>>() {}.getType());
          checkArgumentNotNull(json, "Can not get JSON from Salesforce input string");
          LinkedTreeMap fieldMap = (LinkedTreeMap) json.get(SALESFORCE_EVENT);
          if (fieldMap != null) {
            Object id = fieldMap.get(SALESFORCE_REPLAY_ID);
            checkArgumentNotNull(id, "Can not get Replay ID from Salesforce input string");
            // Gson deserializes JSON numbers into untyped maps as Double.
            return ((Double) id).longValue();
          }
        } catch (Exception e) {
          LOG.error("Can not get offset from json", e);
        }
      }
      // Fall back to offset 0 if the event is null, missing replayId, or malformed.
      return 0L;
    };
  }
}
