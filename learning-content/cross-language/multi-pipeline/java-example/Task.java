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

// beam-playground:
//   name: multi-pipeline
//   description: Multi pipeline example.
//   multifile: false
//   context_line: 33
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   never_run: true
//   tags:
//     - hellobeam

// Fixed upstream quirk: added missing imports so this cross-language snippet compiles cleanly as a reference.
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.python.PythonExternalTransform;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.Validation.Required;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.util.PythonCallableSource;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/*
 * Purpose:
 * Demonstrates a cross-language Beam pipeline where Java reads and tokenizes text, then invokes a Python DataframeTransform.
 * Beginners learn how Beam Schemas, Row objects, PythonExternalTransform, custom PipelineOptions, and Metrics work together.
 *
 * Apache Beam concepts used in this example:
 * 1. Cross-Language Transform (PythonExternalTransform):
 *    Invokes a Python transform (apache_beam.dataframe.transforms.DataframeTransform) from a Java pipeline via an expansion service.
 * 2. Beam Schema and Row:
 *    Attaches a named, typed schema (word: STRING, count: INT32) so Java and Python SDKs can exchange records cleanly.
 * 3. TextIO.read() and TextIO.write():
 *    Reads input lines from a text file and writes formatted word-count strings to output files.
 * 4. DoFn, ParDo, and SimpleFunction:
 *    Tokenizes lines into Row elements (ExtractWordsFn) and formats counted Rows as printable text (FormatAsTextFn).
 * 5. Custom PipelineOptions:
 *    Defines validated CLI flags (inputFile, output, expansionService) with @Description, @Default, and @Required annotations.
 * 6. Metrics (Counter and Distribution):
 *    Tracks empty line counts and line length distribution across distributed workers.
 */
public class Task {
    public static final String TOKENIZER_PATTERN = "[^\\p{L}]+";

    // Extract the words and create the rows for counting.
    // Static (serializable) DoFn emitting schema-typed Row objects so the downstream Python transform can read them.
    static class ExtractWordsFn extends DoFn<String, Row> {
        // Beam Schema gives each Row named, typed fields for cross-language compatibility.
        public static final Schema SCHEMA =
                Schema.of(
                        Schema.Field.of("word", Schema.FieldType.STRING),
                        Schema.Field.of("count", Schema.FieldType.INT32));
        // Beam Metrics track counters and distributions across distributed workers.
        private final Counter emptyLines = Metrics.counter(ExtractWordsFn.class, "emptyLines");
        private final Distribution lineLenDist =
                Metrics.distribution(ExtractWordsFn.class, "lineLenDistro");

        // @Element injects the current input element; OutputReceiver emits zero or more output Rows.
        @ProcessElement
        public void processElement(@Element String element, OutputReceiver<Row> receiver) {
            lineLenDist.update(element.length());
            if (element.trim().isEmpty()) {
                emptyLines.inc();
            }

            // Split the line into words.
            String[] words = element.split(TOKENIZER_PATTERN, -1);

            // Output each word encountered into the output PCollection.
            for (String word : words) {
                if (!word.isEmpty()) {
                    receiver.output(
                            Row.withSchema(SCHEMA)
                                    .withFieldValue("word", word)
                                    .withFieldValue("count", 1)
                                    .build());
                }
            }
        }
    }

    /**
     * A SimpleFunction that converts a counted row into a printable string.
     */
    public static class FormatAsTextFn extends SimpleFunction<Row, String> {
        @Override
        public String apply(Row input) {
            return input.getString("word") + ": " + input.getInt32("count");
        }
    }

    /**
     * Options supported by {@link PythonDataframeWordCount}.
     */
    public interface WordCountOptions extends PipelineOptions {

        /**
         * By default, this example reads from a public dataset containing the text of King Lear. Set
         * this option to choose a different input file or glob.
         */
        @Description("Path of the file to read from")
        @Default.String("gs://apache-beam-samples/shakespeare/kinglear.txt")
        String getInputFile();

        void setInputFile(String value);

        /**
         * Set this required option to specify where to write the output.
         */
        @Description("Path of the file to write to")
        @Required
        String getOutput();

        void setOutput(String value);

        /**
         * Set this option to specify Python expansion service URL.
         */
        @Description("URL of Python expansion service")
        String getExpansionService();

        void setExpansionService(String value);
    }

    /*
     * Constructs and executes the cross-language word-count pipeline using the provided validated options.
     */
    static void runWordCount(WordCountOptions options) {
        options.setOutput("input.txt");
        // Create the Pipeline object from the validated options.
        Pipeline p = Pipeline.create(options);

        // Read lines from TextIO, convert them to schema-typed Rows, and delegate grouping/summing
        // to a Python DataframeTransform via the Beam Expansion Service (cross-language transform).
        p.apply("ReadLines", TextIO.read().from(options.getInputFile()))
                .apply(ParDo.of(new ExtractWordsFn()))
                // Attach the Row Schema so Beam can encode/decode Rows between Java and Python SDKs.
                .setRowSchema(ExtractWordsFn.SCHEMA)
                .apply(
                        PythonExternalTransform.<PCollection<Row>, PCollection<Row>>from(
                                        "apache_beam.dataframe.transforms.DataframeTransform",
                                        options.getExpansionService())
                                .withKwarg("func", PythonCallableSource.of("lambda df: df.groupby('word').sum()"))
                                .withKwarg("include_indexes", true))
                .apply(MapElements.via(new FormatAsTextFn()))
                .apply("WriteCounts", TextIO.write().to(options.getOutput()));

        // Lazy execution: run() submits the cross-language DAG and waitUntilFinish() blocks until done.
        p.run().waitUntilFinish();
    }

    /*
     * Entry point: parses and validates CLI arguments into WordCountOptions and launches the pipeline.
     */
    public static void main(String[] args) {
        WordCountOptions options =
                PipelineOptionsFactory.fromArgs(args).withValidation().as(WordCountOptions.class);

        runWordCount(options);
    }
}