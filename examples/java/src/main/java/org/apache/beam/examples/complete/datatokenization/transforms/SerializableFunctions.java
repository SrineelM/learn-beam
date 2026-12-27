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
package org.apache.beam.examples.complete.datatokenization.transforms;

import com.google.common.base.MoreObjects;
import java.time.Instant;
import java.util.ArrayList;
import org.apache.beam.examples.complete.datatokenization.utils.FailsafeElement;
import org.apache.beam.sdk.transforms.SerializableFunction;

/** The {@link SerializableFunctions} class to store static Serializable functions. */
/*
 * Purpose:
 * Stores reusable, serializable lambda functions for formatting dead-letter error records.
 * Beginners learn why functions passed to distributed Beam transforms must implement SerializableFunction.
 *
 * Apache Beam concepts used in this file:
 * 1. SerializableFunction:
 *    A Java function interface that Beam can serialize and execute on remote worker nodes.
 * 2. FailsafeElement:
 *    A wrapper carrying an original record alongside its error message and stack trace for dead-letter logging.
 */
public class SerializableFunctions {

  // SerializableFunction can be shipped to remote Beam workers to format dead-letter errors as CSV lines.
  private static final SerializableFunction<FailsafeElement<String, String>, String>
      csvErrorConverter =
          (FailsafeElement<String, String> failsafeElement) -> {
            ArrayList<String> outputRow = new ArrayList<>();
            final String message = failsafeElement.getOriginalPayload();
            String timestamp = Instant.now().toString();
            outputRow.add(timestamp);
            outputRow.add(MoreObjects.firstNonNull(failsafeElement.getErrorMessage(), ""));
            outputRow.add(MoreObjects.firstNonNull(failsafeElement.getStacktrace(), ""));
            // Only set the payload if it's populated on the message.
            if (failsafeElement.getOriginalPayload() != null) {
              outputRow.add(message);
            }

            return String.join(",", outputRow);
          };

  /*
   * Returns a serializable function that converts a FailsafeElement<String, String> into a CSV line
   * containing timestamp, error message, stack trace, and the original payload (when present).
   */
  public static SerializableFunction<FailsafeElement<String, String>, String>
      getCsvErrorConverter() {
    return csvErrorConverter;
  }
}
