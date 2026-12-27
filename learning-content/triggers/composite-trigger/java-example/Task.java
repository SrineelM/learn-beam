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
//   name: composite-trigger
//   description: Composite trigger example.
//   multifile: false
//   context_line: 50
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

import java.util.Arrays;

/*
 * Purpose:
 * Demonstrates how to combine a processing-time trigger and a data-driven trigger using AfterAll in a composite trigger.
 * Beginners learn how to control when windowed panes emit results based on multiple conditions and pane accumulation mode.
 *
 * Apache Beam concepts used in this example:
 * 1. FixedWindows & Window:
 *    Groups elements into non-overlapping 5-minute windows based on their timestamps.
 * 2. AfterProcessingTime:
 *    A processing-time trigger that fires after a wall-clock delay past the first element in the pane.
 * 3. AfterPane.elementCountAtLeast:
 *    A data-driven trigger that fires once the pane contains at least the specified number of elements.
 * 4. AfterAll (Composite Trigger):
 *    Combines multiple sub-triggers and fires only after every sub-trigger has fired.
 * 5. withAllowedLateness & accumulatingFiredPanes:
 *    Drops late data past window close and retains prior elements in state across multiple firings.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {
        // Parse CLI options and build the pipeline graph (executes lazily on pipeline.run()).
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create a small bounded in-memory PCollection of two strings.
        PCollection<String> input = pipeline.apply(Create.of("first", "second"));

        // Assign elements to non-overlapping 5-minute fixed windows.
        Window<String> window = Window.into(FixedWindows.of(Duration.standardMinutes(5)));

        // Processing-time trigger: fires 1 minute after the first element arrives in a pane (wall-clock time).
        Trigger processingTimeTrigger = AfterProcessingTime.pastFirstElementInPane().plusDelayOf(Duration.standardMinutes(1));
        // Data-driven trigger: fires once the pane contains at least 2 elements.
        Trigger dataDrivenTrigger = AfterPane.elementCountAtLeast(2);

        // Composite trigger with AfterAll: fires only when BOTH sub-triggers have fired.
        // withAllowedLateness(ZERO) drops late elements after the window closes.
        // accumulatingFiredPanes() keeps previous elements in state so each new pane includes prior data.
        PCollection<String> windowed = input.apply(window.triggering(AfterAll.of(Arrays.asList(processingTimeTrigger,dataDrivenTrigger))).withAllowedLateness(Duration.ZERO).accumulatingFiredPanes());

        // Log emitted elements and run the pipeline.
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