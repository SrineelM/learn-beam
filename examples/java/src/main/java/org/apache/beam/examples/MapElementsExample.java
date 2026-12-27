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
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: MapElements
//   description: Demonstration of MapElements transform usage.
//   multifile: false
//   default_example: false
//   context_line: 49
//   categories:
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - transforms
//     - strings
//     - map

/*
 * Purpose:
 * Demonstrates how to apply a one-to-one element transformation using MapElements.
 * Beginners learn how to convert each string to uppercase while preserving Beam type information.
 *
 * Apache Beam concepts used in this example:
 * 1. PipelineOptions and Pipeline:
 *    Configures the runner (DirectRunner by default) and builds the lazy execution graph.
 * 2. PCollection and Create:
 *    Represents an immutable distributed collection and initializes it from in-memory strings.
 * 3. MapElements and SimpleFunction:
 *    Applies a 1-to-1 function to every element; SimpleFunction retains Java generic types for coders.
 * 4. ParDo, DoFn, and @ProcessElement:
 *    Executes custom per-element logic to log elements before and after transformation.
 */
public class MapElementsExample {
  /*
   * Builds and executes a pipeline that maps {"one", "two", "three", "four"} to uppercase
   * strings and logs both the input and output PCollections.
   */
  public static void main(String[] args) {
    // PipelineOptions holds runner configuration (defaults to DirectRunner locally).
    PipelineOptions options = PipelineOptionsFactory.create();
    // Create the Pipeline graph that will hold our data sources and transforms.
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create.of builds an in-memory PCollection from the given Java values.
    PCollection<String> strings = pipeline.apply(Create.of("one", "two", "three", "four"));
    // MapElements applies a 1-to-1 function to every element; SimpleFunction preserves type info for Beam coders.
    PCollection<String> upperCaseStrings =
        strings.apply(
            MapElements.via(
                new SimpleFunction<String, String>() {
                  @Override
                  public String apply(String s) {
                    return s.toUpperCase();
                  }
                }));
    // [END main_section]
    // ParDo runs a DoFn over each element; here we log both before and after the map transform.
    strings.apply(ParDo.of(new LogOutput<>("PCollection element before MapElements transform: ")));
    upperCaseStrings.apply(
        ParDo.of(new LogOutput<>("PCollection element after MapElements transform: ")));
    // Trigger execution of the pipeline graph.
    pipeline.run();
  }

  /*
   * Reusable pass-through DoFn<T, T> that logs each element with a prefix and forwards it unchanged.
   * Declared static so Beam can serialize it across workers without an outer instance reference.
   */
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    /*
     * Invoked once per input element. @Element injects the value and OutputReceiver emits it.
     */
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      // Emit the element downstream so this DoFn acts as a pass-through.
      receiver.output(element);
    }
  }
}
