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
package org.apache.beam.examples;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reify;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TimestampedValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: Reify
//   description: Demonstration of Reify transform usage.
//   multifile: false
//   default_example: false
//   context_line: 46
//   categories:
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - transforms

/*
 * Purpose:
 * Demonstrates how to expose implicit element timestamps explicitly using Reify.timestamps().
 * Beginners learn that every Beam element carries hidden event-time metadata accessible as TimestampedValue.
 *
 * Apache Beam concepts used in this example:
 * 1. PipelineOptions and Pipeline:
 *    Configures the runner (DirectRunner by default) and builds the lazy execution graph.
 * 2. PCollection and Create:
 *    Represents an immutable distributed collection seeded from in-memory strings.
 * 3. Reify.timestamps() and TimestampedValue:
 *    Materializes each element's implicit event-time timestamp into an explicit wrapper object.
 * 4. ParDo, DoFn, and @ProcessElement:
 *    Logs each TimestampedValue<String> element.
 */
public class ReifyExample {
  /*
   * Builds and executes a pipeline that reifies implicit timestamps on {"apple", "banana", "cherry"}
   * and logs each resulting TimestampedValue.
   */
  public static void main(String[] args) {
    // Create default PipelineOptions (uses DirectRunner locally) and build the Pipeline.
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create an in-memory PCollection; Beam attaches an implicit event-time timestamp to every element.
    PCollection<String> words = pipeline.apply(Create.of("apple", "banana", "cherry"));
    // Reify.timestamps() exposes that hidden metadata as an explicit TimestampedValue<T> wrapper.
    PCollection<TimestampedValue<String>> reified = words.apply(Reify.timestamps());
    // [END main_section]
    // Log each value alongside its explicit timestamp.
    reified.apply(ParDo.of(new LogOutput<>("PCollection element after Reify.timestamps(): ")));
    // Execute the pipeline.
    pipeline.run();
  }

  /*
   * Pass-through DoFn<T, T> that logs each element with a prefix and forwards it downstream.
   */
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    /*
     * Invoked once per TimestampedValue; forwards it downstream unchanged.
     */
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
