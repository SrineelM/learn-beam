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
import org.apache.beam.sdk.transforms.Regex;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: Regex
//   description: Demonstration of Regex transform usage.
//   multifile: false
//   default_example: false
//   context_line: 48
//   categories:
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - transforms
//     - strings
//     - regex

/*
 * Purpose:
 * Demonstrates how to filter strings against a regular expression using Regex.matches().
 * Beginners learn how to keep only elements matching a full-string pattern without writing a custom DoFn.
 *
 * Apache Beam concepts used in this example:
 * 1. PipelineOptions and Pipeline:
 *    Configures the runner (DirectRunner by default) and builds the lazy execution graph.
 * 2. PCollection and Create:
 *    Represents an immutable distributed collection seeded from in-memory candidate strings.
 * 3. Regex.matches():
 *    A built-in filtering transform that emits only strings matching the entire regex pattern.
 * 4. ParDo, DoFn, and @ProcessElement:
 *    Logs each matching email address downstream.
 */
public class RegexExample {
  /*
   * Builds and executes a pipeline that filters candidate strings to keep valid email addresses.
   */
  public static void main(String[] args) {
    // Create default PipelineOptions (uses DirectRunner locally) and build the Pipeline.
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create an in-memory PCollection of candidate strings.
    PCollection<String> emails =
        pipeline.apply(
            Create.of(
                "johndoe@gmail.com",
                "sarahsmith@yahoo.com",
                "mikebrown@outlook.com",
                "amandajohnson",
                "davidlee",
                "emilyrodriguez"));

    // Regex.matches() filters the PCollection, keeping only elements whose full string matches the pattern.
    PCollection<String> result =
        emails.apply(Regex.matches("([a-zA-Z0-9._%-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,6})"));
    // [END main_section]
    // Log each matching email address.
    result.apply(ParDo.of(new LogOutput<>("PCollection after Regex transform: ")));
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
     * Invoked once per input element; forwards it downstream unchanged.
     */
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
