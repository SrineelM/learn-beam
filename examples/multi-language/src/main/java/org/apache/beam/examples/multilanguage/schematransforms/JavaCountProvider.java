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
package org.apache.beam.examples.multilanguage.schematransforms;

import static org.apache.beam.examples.multilanguage.schematransforms.JavaCountProvider.Configuration;

import com.google.auto.service.AutoService;
import com.google.auto.value.AutoValue;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.transforms.SchemaTransform;
import org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider;
import org.apache.beam.sdk.schemas.transforms.TypedSchemaTransformProvider;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.util.Preconditions;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;

/*
 * Purpose:
 * Exposes a SchemaTransform that counts occurrences of each input word Row and emits
 * (word, count) Rows. Beginners learn how to combine Count.perElement() and MapElements
 * inside a SchemaTransformProvider for cross-language pipelines.
 *
 * Apache Beam concepts used in this example:
 * 1. TypedSchemaTransformProvider:
 *    Publishes a SchemaTransform under a unique identifier for discovery via @AutoService.
 * 2. SchemaTransform and PCollectionRowTuple:
 *    Standard cross-language interface mapping named input Row PCollections to output Row PCollections.
 * 3. Count.perElement():
 *    Aggregates identical Row elements by grouping/shuffling across workers and emitting counts.
 * 4. MapElements and Schema/Row:
 *    Reshapes KV<Row, Long> counts into structured output Rows matching OUTPUT_SCHEMA.
 */
// Exposes a schema-based word-count transform for cross-language discovery via @AutoService.
@AutoService(SchemaTransformProvider.class)
public class JavaCountProvider extends TypedSchemaTransformProvider<Configuration> {
  // Unique identifier referenced by external SDKs (Python, Go, Beam YAML) to invoke this transform.
  @Override
  public String identifier() {
    return "beam:schematransform:org.apache.beam:count:v1";
  }

  /*
   * Instantiates JavaCountTransform. Configuration is empty because no options are needed.
   */
  @Override
  protected SchemaTransform from(Configuration configuration) {
    return new JavaCountTransform();
  }

  /*
   * SchemaTransform that counts occurrences of each Row from input "input" and outputs
   * structured Rows with fields ("word": String, "count": Int64) under key "output".
   */
  // Counts occurrences of each input Row and outputs structured Rows with (word, count) fields.
  static class JavaCountTransform extends SchemaTransform {
    static final Schema OUTPUT_SCHEMA =
        Schema.builder().addStringField("word").addInt64Field("count").build();

    @Override
    public PCollectionRowTuple expand(PCollectionRowTuple input) {
      // Count.perElement() counts identical input Rows; MapElements reshapes KV<Row, Long> into OUTPUT_SCHEMA.
      PCollection<Row> wordCounts =
          input
              .get("input")
              .apply(Count.perElement())
              .apply(
                  MapElements.into(TypeDescriptors.rows())
                      .via(
                          kv ->
                              Row.withSchema(OUTPUT_SCHEMA)
                                  .withFieldValue(
                                      "word",
                                      Preconditions.checkStateNotNull(
                                          kv.getKey().getString("word")))
                                  .withFieldValue("count", kv.getValue())
                                  .build()))
              // Attach OUTPUT_SCHEMA so downstream transforms and other SDKs know the Row layout.
              .setRowSchema(OUTPUT_SCHEMA);

      return PCollectionRowTuple.of("output", wordCounts);
    }
  }

  // Empty schema-backed config because this transform requires no parameters.
  @DefaultSchema(AutoValueSchema.class)
  @AutoValue
  public abstract static class Configuration {}
}
