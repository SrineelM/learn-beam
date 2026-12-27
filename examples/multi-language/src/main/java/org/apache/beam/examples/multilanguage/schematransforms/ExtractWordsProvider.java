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

import static org.apache.beam.examples.multilanguage.schematransforms.ExtractWordsProvider.Configuration;

import com.google.auto.service.AutoService;
import com.google.auto.value.AutoValue;
import java.util.Arrays;
import java.util.List;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaFieldDescription;
import org.apache.beam.sdk.schemas.transforms.SchemaTransform;
import org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider;
import org.apache.beam.sdk.schemas.transforms.TypedSchemaTransformProvider;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.util.Preconditions;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;

/*
 * Purpose:
 * Exposes a SchemaTransform that splits input text lines into word Rows while dropping
 * configured words. Beginners learn how TypedSchemaTransformProvider, @AutoValue configs,
 * and PCollectionRowTuple make Java transforms usable from Python, Go, and Beam YAML.
 *
 * Apache Beam concepts used in this example:
 * 1. TypedSchemaTransformProvider:
 *    Registers a SchemaTransform with a unique identifier and a strongly typed configuration
 *    object automatically deserialized from a Beam Row.
 * 2. SchemaTransform and PCollectionRowTuple:
 *    Define transforms whose inputs and outputs are named PCollections of structured Rows.
 * 3. Schema and Row:
 *    Beam's language-neutral tabular data model enabling zero-boilerplate cross-language APIs.
 * 4. ParDo and DoFn:
 *    Execute the line-splitting logic element-wise across workers.
 */
/** Splits a line into separate words and returns each word. */
// @AutoService registers this SchemaTransformProvider for discovery by the expansion service
// and other SDKs (e.g., Python SchemaAwareExternalTransform or YAML pipelines).
@AutoService(SchemaTransformProvider.class)
public class ExtractWordsProvider extends TypedSchemaTransformProvider<Configuration> {

  // Globally unique identifier used to look up this SchemaTransform cross-language.
  @Override
  public String identifier() {
    return "beam:schematransform:org.apache.beam:extract_words:v1";
  }

  // TypedSchemaTransformProvider deserializes the cross-language config Row into Configuration.
  @Override
  protected SchemaTransform from(Configuration configuration) {
    return new ExtractWordsTransform(configuration);
  }

  // SchemaTransform operates on named PCollection<Row> inputs and outputs (PCollectionRowTuple).
  static class ExtractWordsTransform extends SchemaTransform {
    private static final Schema OUTPUT_SCHEMA = Schema.builder().addStringField("word").build();
    private final List<String> drop;

    ExtractWordsTransform(Configuration configuration) {
      this.drop = configuration.getDrop();
    }

    /*
     * Splits each input Row's "line" string on non-letter characters, filters out dropped words,
     * and emits one Row("word") per remaining word under the named output "output".
     */
    @Override
    public PCollectionRowTuple expand(PCollectionRowTuple input) {
      return PCollectionRowTuple.of(
          "output",
          input
              .getSinglePCollection()
              .apply(
                  ParDo.of(
                      new DoFn<Row, Row>() {
                        @ProcessElement
                        public void process(@Element Row element, OutputReceiver<Row> receiver) {
                          // Split the line into words.
                          String line = Preconditions.checkStateNotNull(element.getString("line"));
                          String[] words = line.split("[^\\p{L}]+", -1);
                          // Keep only words not listed in `drop`, then wrap each word in a Row.
                          Arrays.stream(words)
                              .filter(w -> !drop.contains(w))
                              .forEach(
                                  word ->
                                      receiver.output(
                                          Row.withSchema(OUTPUT_SCHEMA)
                                              .withFieldValue("word", word)
                                              .build()));
                        }
                      }))
              .setRowSchema(OUTPUT_SCHEMA));
    }
  }

  // Schema-backed @AutoValue config; field descriptions surface in generated cross-language docs.
  @DefaultSchema(AutoValueSchema.class)
  @AutoValue
  public abstract static class Configuration {
    public static Builder builder() {
      return new AutoValue_ExtractWordsProvider_Configuration.Builder();
    }

    @SchemaFieldDescription("List of words to drop.")
    public abstract List<String> getDrop();

    @AutoValue.Builder
    public abstract static class Builder {
      public abstract Builder setDrop(List<String> foo);

      public abstract Configuration build();
    }
  }
}
