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
//   name: sliding-time-window
//   description: Sliding time window example.
//   multifile: false
//   context_line: 47
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Min;
import org.apache.beam.sdk.transforms.windowing.*;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.joda.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Demonstrates how to assign elements to overlapping, fixed-duration windows using SlidingWindows.
 * Beginners learn how sliding windows evaluate moving time intervals (30s wide, advancing every 5s).
 *
 * Apache Beam concepts used in this example:
 * 1. SlidingWindows & Window.into(...):
 *    Groups elements into overlapping windows of fixed size (30s) that start at a regular period (5s).
 * 2. Create.of():
 *    Builds a bounded in-memory PCollection of strings.
 * 3. DoFn & ParDo:
 *    Logs and re-emits each windowed element using LogStrings.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {

        LOG.info("Running Task");

        // Parse CLI options and build the pipeline graph (executes lazily on pipeline.run()).
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create a bounded in-memory PCollection of words.
        PCollection<String> input =
                pipeline.apply(
                        Create.of("To", "be", "or", "not", "to", "be","that", "is", "the", "question")
                );

        // Assign elements to overlapping SlidingWindows: each window is 30 seconds wide,
        // and a new window starts every 5 seconds (so an element falls into multiple windows).
        PCollection<String> slidingWindowedItems = input.apply(
                Window.<String>into(SlidingWindows.of(Duration.standardSeconds(30)).every(Duration.standardSeconds(5))));

        // Log each windowed word and trigger pipeline execution.
        slidingWindowedItems.apply("Log words", ParDo.of(new LogStrings()));


        pipeline.run();
    }


    /*
     * Logs each incoming string and forwards it unchanged downstream.
     * Input: "To" -> Output: "To" (with INFO log).
     */
    public static class LogStrings extends DoFn<String, String> {

        @ProcessElement
        public void processElement(ProcessContext c) throws Exception {
            LOG.info("Processing word: {}", c.element());
            c.output(c.element());
        }
    }
}
