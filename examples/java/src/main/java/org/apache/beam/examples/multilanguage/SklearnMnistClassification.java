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
package org.apache.beam.examples.multilanguage;

import com.google.common.base.Splitter;
import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.extensions.python.transforms.RunInference;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.Validation.Required;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/**
 * An example Java Multi-language pipeline that Performs image classification on handwritten digits
 * from the <a href="https://en.wikipedia.org/wiki/MNIST_database">MNIST</a> database.
 *
 * <p>For more details and instructions for running this please see <a
 * href="https://github.com/apache/beam/tree/master/examples/multi-language">here</a>.
 */
/*
 * Purpose:
 * Classifies handwritten MNIST digits in Java by invoking Python's scikit-learn RunInference.
 * Beginners learn how to parse CSV features into KV pairs and run ML inference across languages.
 *
 * Apache Beam concepts used in this example:
 * 1. PipelineOptions and Validation:
 *    Declares CLI flags for input CSV, output path, pickled model URI, and Python expansion service.
 * 2. TextIO.read() and TextIO.write():
 *    Reads input CSV lines and writes "expected_label,predicted_digit" result lines.
 * 3. Filter and SerializableFunction:
 *    Drops the CSV header row before parsing pixel values.
 * 4. MapElements and SimpleFunction:
 *    Converts CSV lines to KV<Long, Iterable<Long>> inputs and formats inference Row outputs.
 * 5. Schema, Row, and VarLongCoder:
 *    Defines the output Row schema and key coder used across the Java-to-Python boundary.
 * 6. Cross-language RunInference:
 *    Delegates batched scikit-learn model predictions to Python workers via an expansion service.
 */
public class SklearnMnistClassification {

  /**
   * We generate a Python function that produces a KV sklearn model loader and use that to
   * instantiate {@link RunInference}. Note that {@code RunInference} can be instantiated with any
   * arbitrary function that produces a model loader.
   */
  private String getModelLoaderScript() {
    // Inline Python script executed by the expansion service to load the pickled sklearn model.
    String s = "from apache_beam.ml.inference.sklearn_inference import SklearnModelHandlerNumpy\n";
    s = s + "from apache_beam.ml.inference.base import KeyedModelHandler\n";
    s = s + "def get_model_handler(model_uri):\n";
    s = s + "  return KeyedModelHandler(SklearnModelHandlerNumpy(model_uri))\n";

    return s;
  }

  /** Filters out the header of the dataset that should not be used for the computation. */
  static class FilterNonRecordsFn implements SerializableFunction<String, Boolean> {

    @Override
    public Boolean apply(String input) {
      return !input.startsWith("label");
    }
  }

  /**
   * Seperates our input records to label and data. Each input record is a set of comma separated
   * string digits where first digit is the label and rest are data (pixels that represent the
   * digit).
   */
  static class RecordsToLabeledPixelsFn extends SimpleFunction<String, KV<Long, Iterable<Long>>> {

    @Override
    public KV<Long, Iterable<Long>> apply(String input) {
      String[] data = Splitter.on(',').splitToList(input).toArray(new String[] {});
      Long label = Long.valueOf(data[0]);
      List<Long> pixels = new ArrayList<Long>();
      for (int i = 1; i < data.length; i++) {
        pixels.add(Long.valueOf(data[i]));
      }

      return KV.of(label, pixels);
    }
  }

  /** Formats the output to a mapping from the expected digit to the inferred digit. */
  static class FormatOutput extends SimpleFunction<KV<Long, Row>, String> {

    @Override
    public String apply(KV<Long, Row> input) {
      return input.getKey() + "," + input.getValue().getString("inference");
    }
  }

  /*
   * Builds and executes the MNIST inference pipeline using the supplied options and expansion service.
   */
  void runExample(SklearnMnistClassificationOptions options, String expansionService) {
    // Schema of the output PCollection Row type to be provided to the RunInference transform.
    Schema schema =
        Schema.of(
            Schema.Field.of("example", Schema.FieldType.array(Schema.FieldType.INT64)),
            Schema.Field.of("inference", FieldType.STRING));

    Pipeline pipeline = Pipeline.create(options);
    // Read CSV lines, skip the header, and parse each row into KV<label, pixels>.
    PCollection<KV<Long, Iterable<Long>>> col =
        pipeline
            .apply(TextIO.read().from(options.getInput()))
            .apply(Filter.by(new FilterNonRecordsFn()))
            .apply(MapElements.via(new RecordsToLabeledPixelsFn()));
    col.apply(
            // Cross-language RunInference delegates batched model prediction to Python workers.
            // VarLongCoder encodes the KV key across the Java <-> Python language boundary.
            RunInference.ofKVs(getModelLoaderScript(), schema, VarLongCoder.of())
                .withKwarg("model_uri", options.getModelPath())
                .withExpansionService(expansionService))
        .apply(MapElements.via(new FormatOutput()))
        .apply(TextIO.write().to(options.getOutput()));

    pipeline.run().waitUntilFinish();
  }

  /*
   * Custom PipelineOptions exposing input CSV, output prefix, model URI, and expansion service URL.
   */
  public interface SklearnMnistClassificationOptions extends PipelineOptions {

    @Description("Path to an input file that contains labels and pixels to feed into the model")
    @Default.String("gs://apache-beam-samples/multi-language/mnist/example_input.csv")
    String getInput();

    void setInput(String value);

    @Description("Path for storing the output")
    @Required
    String getOutput();

    void setOutput(String value);

    @Description(
        "Path to a model file that contains the pickled file of a scikit-learn model trained on MNIST data")
    @Default.String("gs://apache-beam-samples/multi-language/mnist/example_model")
    String getModelPath();

    void setModelPath(String value);

    /** Set this option to specify Python expansion service URL. */
    @Description("URL of Python expansion service")
    @Default.String("")
    String getExpansionService();

    void setExpansionService(String value);
  }

  /*
   * Parses CLI arguments into SklearnMnistClassificationOptions and invokes runExample().
   */
  public static void main(String[] args) {
    SklearnMnistClassificationOptions options =
        PipelineOptionsFactory.fromArgs(args).as(SklearnMnistClassificationOptions.class);
    SklearnMnistClassification example = new SklearnMnistClassification();
    example.runExample(options, options.getExpansionService());
  }
}
