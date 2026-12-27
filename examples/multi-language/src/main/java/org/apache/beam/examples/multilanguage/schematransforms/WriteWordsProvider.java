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

import static org.apache.beam.examples.multilanguage.schematransforms.WriteWordsProvider.Configuration;

import com.google.auto.service.AutoService;
import com.google.auto.value.AutoValue;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaFieldDescription;
import org.apache.beam.sdk.schemas.transforms.SchemaTransform;
import org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider;
import org.apache.beam.sdk.schemas.transforms.TypedSchemaTransformProvider;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.util.Preconditions;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.TypeDescriptors;

/*
 * Purpose:
 * Exposes a sink SchemaTransform that extracts the "line" field from input Rows and writes
 * them to text files using TextIO. Beginners learn how to wrap a Java IO sink as a
 * cross-language SchemaTransform returning PCollectionRowTuple.empty().
 *
 * Apache Beam concepts used in this example:
 * 1. TypedSchemaTransformProvider:
 *    Registers the sink transform and converts cross-language config Rows into Configuration.
 * 2. SchemaTransform and PCollectionRowTuple:
 *    Reads the named "input" PCollection<Row> and returns an empty tuple because sinks produce no output.
 * 3. MapElements:
 *    Extracts the "line" String field from each Row before writing.
 * 4. TextIO.write():
 *    Built-in Beam sink that writes a PCollection<String> to sharded files at filePathPrefix.
 */
// Registers a schema-based sink transform so external SDKs can write Rows via Java's TextIO.
@AutoService(SchemaTransformProvider.class)
public class WriteWordsProvider extends TypedSchemaTransformProvider<Configuration> {
  // Unique identifier used to invoke this transform from Python, Go, or Beam YAML.
  @Override
  public String identifier() {
    return "beam:schematransform:org.apache.beam:write_words:v1";
  }

  /*
   * Instantiates WriteWordsTransform with the output file path prefix from Configuration.
   */
  @Override
  protected SchemaTransform from(Configuration configuration) {
    return new WriteWordsTransform(configuration);
  }

  /*
   * Sink SchemaTransform that maps each input Row's "line" field to a String and writes
   * the resulting PCollection<String> using TextIO.write().
   */
  // Extracts the "line" string field from each input Row and writes it to sharded text files.
  static class WriteWordsTransform extends SchemaTransform {
    private final String filePathPrefix;

    WriteWordsTransform(Configuration configuration) {
      this.filePathPrefix = configuration.getFilePathPrefix();
    }

    @Override
    public PCollectionRowTuple expand(PCollectionRowTuple input) {
      input
          .get("input")
          .apply(
              MapElements.into(TypeDescriptors.strings())
                  .via(row -> Preconditions.checkStateNotNull(row.getString("line"))))
          .apply(TextIO.write().to(filePathPrefix));

      // Sink transforms produce no output PCollections.
      return PCollectionRowTuple.empty(input.getPipeline());
    }
  }

  // Immutable @AutoValue configuration converted automatically to/from a Beam Row schema.
  @DefaultSchema(AutoValueSchema.class)
  @AutoValue
  public abstract static class Configuration {
    public static Builder builder() {
      return new AutoValue_WriteWordsProvider_Configuration.Builder();
    }

    @SchemaFieldDescription("Writes to output files with this prefix.")
    public abstract String getFilePathPrefix();

    @AutoValue.Builder
    public abstract static class Builder {
      public abstract Builder setFilePathPrefix(String filePathPrefix);

      public abstract Configuration build();
    }
  }
}
