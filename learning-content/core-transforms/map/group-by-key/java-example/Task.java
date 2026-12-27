// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// beam-playground:
//   name: group-by-key
//   description: GroupByKey example.
//   multifile: false
//   context_line: 43
//   categories:
//     - Quickstart
//   complexity: MEDIUM
//   tags:
//     - hellobeam

import static org.apache.beam.sdk.values.TypeDescriptors.kvs;
import static org.apache.beam.sdk.values.TypeDescriptors.strings;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.transforms.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Keys words by their starting letter and groups matching words together using GroupByKey.
 * Beginners learn how Beam shuffles KV<K, V> elements so all values sharing a key arrive together as an Iterable.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline, PipelineOptions & PipelineOptionsFactory:
 *    Builds the pipeline execution graph and parses command-line options.
 *
 * 2. PCollection & Create:
 *    Creates an immutable, bounded PCollection of word strings.
 *
 * 3. MapElements, KV<K, V> & TypeDescriptors.kvs():
 *    Wraps each word as KV(firstLetter, word) and provides runtime type metadata
 *    lost to Java lambda type erasure.
 *
 * 4. GroupByKey:
 *    A core transform that triggers a shuffle across workers to collect all
 *    values for the same key into KV<K, Iterable<V>>.
 *
 * 5. ParDo, DoFn, @ProcessElement & ProcessContext:
 *    Logs each grouped key and its Iterable of words.
 *
 * 6. Pipeline.run():
 *    Triggers lazy execution of the pipeline graph.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {
        // Build PipelineOptions from CLI args and initialize the Pipeline DAG.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // List of elements
        PCollection<String> input =
                pipeline.apply(
                        Create.of("apple", "ball", "car", "bear", "cheetah", "ant")
                );

        // The applyTransform() converts [words] to [output]
        PCollection<KV<String, Iterable<String>>> output = applyTransform(input);

        output.apply("Log", ParDo.of(new LogOutput<KV<String, Iterable<String>>>()));

        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Keys each word by its first letter and groups words sharing the same key.
     *
     * Input: PCollection<String> containing ["apple", "ball", "car", "bear", "cheetah", "ant"]
     * Output: PCollection<KV<String, Iterable<String>>> e.g. KV("a", ["apple", "ant"]), KV("b", ["ball", "bear"]), ...
     */
    // GroupByKey requires KV<K, V> input and collects all values sharing the same key into KV<K, Iterable<V>>
    static PCollection<KV<String, Iterable<String>>> applyTransform(PCollection<String> input) {
        return input
                // First key each word by its first letter; kvs(...) avoids Java generic type erasure on lambdas
                .apply(MapElements.into(kvs(strings(), strings()))
                        .via(word -> KV.of(word.substring(0, 1), word)))

                // Shuffle and group all values with the same key together
                .apply(GroupByKey.create());
    }

    /*
     * A custom DoFn used with ParDo to process and log elements.
     */
    static class LogOutput<T> extends DoFn<T, T> {
        private String prefix;

        LogOutput() {
            this.prefix = "Processing element";
        }

        LogOutput(String prefix) {
            this.prefix = prefix;
        }

        @ProcessElement
        public void processElement(ProcessContext c) throws Exception {
            LOG.info(prefix + ": {}", c.element());
        }
    }
}