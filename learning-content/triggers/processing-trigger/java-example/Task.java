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
//   name: processing-trigger
//   description: Processing trigger example.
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
 * Demonstrates how to configure a processing-time trigger using AfterProcessingTime with a 1-minute delay in fixed windows.
 * Beginners learn how wall-clock processing-time triggers differ from event-time watermarks and data-driven counts.
 *
 * Apache Beam concepts used in this example:
 * 1. FixedWindows & Window:
 *    Groups elements into non-overlapping 5-minute windows.
 * 2. AfterProcessingTime.pastFirstElementInPane().plusDelayOf(...):
 *    Fires a window pane 1 minute of wall-clock time after its first element arrives.
 * 3. withAllowedLateness & discardingFiredPanes:
 *    Drops late data arriving after window closure and resets pane state after each firing.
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

        // Processing-time trigger: fires 1 minute of wall-clock time after the first element arrives in a pane.
        Trigger trigger = AfterProcessingTime.pastFirstElementInPane().plusDelayOf(Duration.standardMinutes(1));

        // withAllowedLateness(ZERO) drops late elements; discardingFiredPanes() resets state after firing.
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