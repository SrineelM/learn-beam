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
//   name: data-driven-trigger
//   description: Data driven trigger example.
//   multifile: false
//   context_line: 48
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.windowing.*;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Demonstrates how to configure a data-driven trigger using AfterPane.elementCountAtLeast within a fixed window.
 * Beginners learn how to trigger window output based on element count and discard fired pane state after each emission.
 *
 * Apache Beam concepts used in this example:
 * 1. FixedWindows & Window:
 *    Assigns elements into non-overlapping 5-minute fixed windows.
 * 2. AfterPane.elementCountAtLeast:
 *    A data-driven trigger that fires when the number of elements buffered in a pane reaches the threshold (100).
 * 3. discardingFiredPanes & withAllowedLateness:
 *    Clears pane state after each firing so subsequent panes contain only new data, and drops late data past window end.
 * 4. Create.of() & ParDo:
 *    Creates an in-memory bounded PCollection and logs elements via a custom DoFn.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {
        // Parse CLI options and build the pipeline graph (executes lazily on pipeline.run()).
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create a small bounded in-memory PCollection of two strings.
        PCollection<String> input = pipeline.apply(Create.of("first", "second"));

        // Group elements into non-overlapping 5-minute fixed windows.
        Window<String> window = Window.into(FixedWindows.of(Duration.standardMinutes(5)));

        // Data-driven trigger: fires once a pane has received at least 100 elements.
        Trigger trigger = AfterPane.elementCountAtLeast(100);

        // discardingFiredPanes() clears window state after each firing so future panes contain only new data.
        // withAllowedLateness(Duration.ZERO) ignores late data arriving after window closure.
        PCollection<String> windowed = input.apply(window.triggering(trigger).withAllowedLateness(Duration.ZERO).discardingFiredPanes());

        // Log elements and trigger pipeline execution.
        windowed.apply("Event time trigger", ParDo.of(new LogOutput<>("Result")));

        pipeline.run();
    }

    /*
     * Utility DoFn that logs each element with a configurable prefix.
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