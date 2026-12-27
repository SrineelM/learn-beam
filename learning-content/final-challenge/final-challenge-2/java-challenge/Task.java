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
//   name: FinalChallenge2
//   description: Final challenge 2.
//   multifile: true
//   files:
//     - name: analysis.csv
//   context_line: 50
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.FlatMapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;

/*
 * Purpose:
 * Provides a starter template for Final Challenge 2: sentiment analysis of King Lear words against a CSV lexicon.
 * Beginners prepare to parse schema-typed Rows, use side inputs, partition by sentiment, and count matches globally.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Parses and validates CLI flags into PipelineOptions and builds the execution graph.
 * 2. Beam Schema:
 *    Defines the 8 string fields matching each column of the sentiment lexicon file (analysis.csv).
 * 3. TextIO.read():
 *    Reads lines from King Lear on GCS and from the local analysis.csv file.
 * 4. FlatMapElements and Filter:
 *    Splits King Lear lines into lowercased words (1-to-many) and drops empty tokens.
 * 5. ParDo and DoFn:
 *    Executes per-element logging in LogOutput while forwarding elements downstream.
 */
public class Task {
    private static final Logger LOG = LoggerFactory.getLogger(Task.class);
    // Unused timing constants from the shared challenge template.
    private static final Integer WINDOW_TIME = 30;
    private static final Integer TIME_OUTPUT_AFTER_FIRST_ELEMENT = 5;
    private static final Integer ALLOWED_LATENESS_TIME = 1;

    // Schema describing each row of the sentiment lexicon CSV (analysis.csv).
    private static final Schema schema = Schema.builder()
            .addField("word", Schema.FieldType.STRING)
            .addField("negative", Schema.FieldType.STRING)
            .addField("positive", Schema.FieldType.STRING)
            .addField("uncertainty", Schema.FieldType.STRING)
            .addField("litigious", Schema.FieldType.STRING)
            .addField("strong", Schema.FieldType.STRING)
            .addField("weak", Schema.FieldType.STRING)
            .addField("constraining", Schema.FieldType.STRING)
            .build();


    /*
     * Entry point: validates CLI arguments into PipelineOptions and launches the challenge pipeline.
     */
    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().create();
        runChallenge(options);
    }

    /*
     * Constructs and executes the challenge pipeline skeleton.
     */
    static void runChallenge(PipelineOptions options) {
        Pipeline pipeline = Pipeline.create(options);

        // Input words from Shakespeare's King Lear (lowercased, split on spaces, non-empty).
        PCollection<String> shakespeare = getPCollection(pipeline);

        // TODO (Challenge goal):
        // 1. Parse analysis.csv in getAnalysisPCollection(...) into Row objects matching `schema`
        //    (skipping the CSV header row) and attach RowCoder.of(schema).
        // 2. Expose the lexicon as a side input (PCollectionView) using View.asList().
        // 3. Match words from `shakespeare` against the side input lexicon inside a DoFn.
        // 4. Partition matched Rows into positive, negative, and neutral PCollections.
        // 5. Count total positive/negative words and those with enhanced effect ("strong" or "weak" != "0"),
        //    then log the counts with LogOutput.
        pipeline.run();
    }

    /*
     * Reads King Lear from GCS, lowercases each line, splits on spaces, and filters out empty words.
     */
    public static PCollection<String> getPCollection(Pipeline pipeline) {
        PCollection<String> rides = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/shakespeare/kinglear.txt"));
        return rides.apply(FlatMapElements.into(TypeDescriptors.strings()).via(line -> Arrays.asList(line.toLowerCase().split(" "))))
                .apply(Filter.by((String word) -> !word.isEmpty()));
    }

    /*
     * Placeholder that reads raw lines from analysis.csv (to be parsed into schema-typed Rows).
     */
    public static PCollection<?> getAnalysisPCollection(Pipeline pipeline) {
        PCollection<String> words = pipeline.apply(TextIO.read().from("analysis.csv"));
        return words;
    }

    /*
     * Helper DoFn that logs each element with a configurable prefix and emits it downstream unchanged.
     */
    static class LogOutput<T> extends DoFn<T, T> {

        private final String prefix;

        LogOutput() {
            this.prefix = "Processing element";
        }

        LogOutput(String prefix) {
            this.prefix = prefix;
        }

        @ProcessElement
        public void processElement(ProcessContext c) {
            LOG.info(prefix + ": " + c.element());
            c.output(c.element());
        }
    }
}
