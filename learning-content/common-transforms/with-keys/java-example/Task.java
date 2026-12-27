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
//   name: With-keys
//   description: WithKeys example.
//   multifile: false
//   context_line: 46
//   categories:
//     - Quickstart
//   complexity: BASIC
//   tags:
//     - hellobeam


import static org.apache.beam.sdk.values.TypeDescriptors.strings;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Converts each fruit string into a KV<String, String> pair keyed by its first letter using WithKeys.
 * Beginners learn how to assign keys to elements and supply type metadata lost to Java generic erasure.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline, PipelineOptions & PipelineOptionsFactory:
 *    Builds the pipeline execution graph and parses command-line options.
 *
 * 2. PCollection:
 *    An immutable, distributed collection of data in Apache Beam.
 *
 * 3. Create:
 *    Creates a bounded PCollection from in-memory elements.
 *
 * 4. WithKeys:
 *    A built-in transform that attaches a computed key to every element,
 *    turning PCollection<V> into PCollection<KV<K, V>>.
 *
 * 5. KV<K, V>:
 *    Beam's immutable key-value pair class used by grouping and per-key transforms.
 *
 * 6. TypeDescriptors / withKeyType():
 *    Supplies runtime type information so Beam can pick the right Coder despite
 *    Java generic type erasure on lambda expressions.
 *
 * 7. ParDo, DoFn, @ProcessElement & ProcessContext:
 *    Applies per-element custom logic to log each resulting KV pair.
 *
 * 8. Pipeline.run():
 *    Triggers lazy execution of the pipeline graph.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {
        // Build PipelineOptions from CLI args and initialize the Pipeline DAG.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create input PCollection (immutable, bounded collection of fruit names).
        PCollection<String> input =
                pipeline.apply(
                        Create.of("apple", "banana", "cherry", "durian", "guava", "melon"));

        // The [words] filtered with the applyTransform()
        PCollection<KV<String, String>> output = applyTransform(input);

        // ParDo logs each KV<key, value> pair.
        output.apply("Log", ParDo.of(new LogOutput<KV<String,String>>("PCollection with-keys value")));

        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Applies WithKeys to pair each fruit name with its first character as the key.
     *
     * withKeyType(strings()) provides Beam the key type lost to Java lambda erasure.
     *
     * Input: PCollection<String> containing ["apple", "banana", ...]
     * Output: PCollection<KV<String, String>> containing [KV.of("a", "apple"), KV.of("b", "banana"), ...]
     */
    static PCollection<KV<String, String>> applyTransform(PCollection<String> input) {
        return input
                .apply(WithKeys.<String, String>of(fruit -> fruit.substring(0, 1))
                        .withKeyType(strings()));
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