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
/*
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// beam-playground:
//   name: TextIO
//   description: TextIO example.
//   multifile: false
//   context_line: 36
//   categories:
//     - Quickstart
//   complexity: BASIC
//   tags:
//     - hellobeam

package org.apache.beam.examples;

import java.util.Arrays;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.FlatMapElements;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.Sample;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;

/*
 * Purpose: Reads Shakespeare's King Lear from Cloud Storage, filters non-empty lines, splits
 * them into words, logs 10-element samples of both, and writes the sampled words to text files.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineOptions:
 *    Pipeline represents the data processing graph; PipelineOptions holds runner configuration.
 * 2. TextIO.read() & TextIO.write():
 *    Built-in I/O transforms to read text files line-by-line and write sharded text output files.
 * 3. Filter.by():
 *    Removes elements that do not match a predicate, producing a new immutable PCollection.
 * 4. FlatMapElements & TypeDescriptors:
 *    Maps each input line to zero or more words while preserving generic type info at runtime.
 * 5. Sample & Flatten.iterables():
 *    Selects a fixed-size random sample as a single Iterable and unpacks it back into elements.
 * 6. ParDo & DoFn:
 *    Executes custom element-wise logging logic in parallel across the PCollection.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);


    /*
     * Builds and executes a pipeline demonstrating text reading, filtering, word splitting,
     * random sampling, logging, and writing output with TextIO.
     */
    public static void main(String[] args) {

        // Build default PipelineOptions to configure the pipeline runner.
        PipelineOptions options = PipelineOptionsFactory.create();

        // Create the Pipeline object with the options we defined above
        Pipeline pipeline = Pipeline.create(options);

        // Concept #1. Read text file content line by line. resulting PCollection contains elements, where each element
        // contains a single line of text from the input file.
        // Filter.by() keeps only elements matching the predicate; each apply() returns a new immutable PCollection.
        PCollection<String> input = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/shakespeare/kinglear.txt"))
                .apply(Filter.by((String line) -> !line.isEmpty()));

        // Concept #2. Output first 10 elements PCollection to the console.
        // Sample.fixedSizeGlobally emits one Iterable<String>, which Flatten.iterables() unpacks into individual Strings.
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(10);

        PCollection<String> sampleLines = input.apply(sample)
                .apply(Flatten.iterables())
                .apply("Log lines", ParDo.of(new LogStrings()));


        //Concept #3. Read text file and split into PCollection of words.
        // FlatMapElements maps 1 input element to 0+ output elements.
        // TypeDescriptors.strings() preserves the output type because Java erases generic types at runtime.
        PCollection<String> words = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/shakespeare/kinglear.txt"))
                .apply(FlatMapElements.into(TypeDescriptors.strings()).via((String line) -> Arrays.asList(line.split("[^\\p{L}]+"))))
                .apply(Filter.by((String word) -> !word.isEmpty()));

        PCollection<String> sampleWords = words.apply(sample)
                .apply(Flatten.iterables())
                .apply("Log words", ParDo.of(new LogStrings()));

        // Concept #4. Write PCollection to text file.
        // TextIO.write() writes sharded output files using "sample-words" as the filename prefix.
        sampleWords.apply(TextIO.write().to("sample-words"));
        // Lazy execution: the pipeline only runs once run() is called; waitUntilFinish() blocks until done.
        pipeline.run().waitUntilFinish();
    }

    /*
     * Pass-through DoFn that logs each String element and emits it unchanged.
     * Input: String (e.g., "KING LEAR"). Output: String ("KING LEAR").
     * Declared static so Beam can serialize it and ship it to workers.
     */
    public static class LogStrings extends DoFn<String, String> {

        // Invoked once per element in the PCollection.
        @ProcessElement
        public void processElement(ProcessContext c) throws Exception {
            LOG.info("Processing element: {}", c.element());
            c.output(c.element());
        }
    }

}
