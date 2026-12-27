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

import static org.apache.beam.examples.complete.datatokenization.DataTokenization.FAILSAFE_ELEMENT_CODER;

import com.google.common.base.Strings;
import org.apache.beam.examples.complete.datatokenization.utils.ErrorConverters;
import org.apache.beam.examples.complete.datatokenization.utils.FailsafeElement;
import org.apache.beam.examples.complete.datatokenization.utils.SchemasUtils;
import org.apache.beam.sdk.transforms.JsonToRow;
import org.apache.beam.sdk.transforms.JsonToRow.ParseResult;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/** The {@link JsonToBeamRow} converts jsons string to beam rows. */
/*
 * Purpose:
 * Converts a PCollection of JSON strings into schema-validated Beam Row objects.
 * Beginners learn how to use JsonToRow with exception reporting to route bad records to a dead-letter path.
 *
 * Apache Beam concepts used in this file:
 * 1. PTransform:
 *    A reusable composite transformation that encapsulates one or more pipeline steps.
 * 2. PCollection & Row Schema:
 *    A distributed dataset of elements; attaching a Schema enables field-name access and schema-aware transforms.
 * 3. JsonToRow & Exception Reporting:
 *    Built-in transform that parses JSON into Rows and splits malformed lines into a separate failed PCollection.
 * 4. MapElements:
 *    Applies a simple 1-to-1 function to wrap parse errors into FailsafeElement objects.
 * 5. Dead-Letter Pattern:
 *    Writes invalid records and their error messages to a separate location instead of failing the pipeline.
 */
public class JsonToBeamRow extends PTransform<PCollection<String>, PCollection<Row>> {

  // marked transient because SchemasUtils is only needed during pipeline construction (expand()).
  private final String failedToParseDeadLetterPath;
  private final transient SchemasUtils schema;

  public JsonToBeamRow(String failedToParseDeadLetterPath, SchemasUtils schema) {
    this.failedToParseDeadLetterPath = failedToParseDeadLetterPath;
    this.schema = schema;
  }

  /*
   * Parses incoming JSON strings into Rows using the configured Beam Schema.
   * When a dead-letter path is set, malformed rows are converted to FailsafeElements and written to TextIO.
   */
  @Override
  @SuppressWarnings("argument")
  public PCollection<Row> expand(PCollection<String> jsons) {
    // Built-in JsonToRow parses JSON strings into schema-validated Beam Rows and separates
    // malformed lines into a dead-letter PCollection when withExceptionReporting() is enabled.
    ParseResult rows =
        jsons.apply(
            "JsonToRow",
            JsonToRow.withExceptionReporting(schema.getBeamSchema()).withExtendedErrorInfo());

    if (failedToParseDeadLetterPath != null) {
      /*
       * Write Row conversion errors to filesystem specified path
       */
      rows.getFailedToParseLines()
          .apply(
              "ToFailsafeElement",
              MapElements.into(FAILSAFE_ELEMENT_CODER.getEncodedTypeDescriptor())
                  .via(
                      (Row errRow) ->
                          FailsafeElement.of(
                                  Strings.nullToEmpty(errRow.getString("line")),
                                  Strings.nullToEmpty(errRow.getString("line")))
                              .setErrorMessage(Strings.nullToEmpty(errRow.getString("err")))))
          .apply(
              "WriteCsvConversionErrorsToFS",
              ErrorConverters.WriteErrorsToTextIO.<String, String>newBuilder()
                  .setErrorWritePath(failedToParseDeadLetterPath)
                  .setTranslateFunction(SerializableFunctions.getCsvErrorConverter())
                  .build());
    }

    // Attach the Beam Schema to the valid output PCollection for downstream schema-aware transforms.
    return rows.getResults().setRowSchema(schema.getBeamSchema());
  }
}
