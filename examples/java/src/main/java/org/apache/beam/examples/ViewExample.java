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

import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.DoFn.SideInput;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: View
//   description: Demonstration of View transform usage.
//   multifile: false
//   default_example: false
//   context_line: 52
//   categories:
//     - Core Transforms
//   complexity: MEDIUM
//   tags:
//     - transforms
//     - views
//     - pairs

/*
 * Purpose:
 * Demonstrates how to turn a small PCollection into a Map side input using View.asMap().
 * Beginners learn the broadcast-join pattern for enriching a main dataset with lookup data.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Parses command-line arguments and constructs the execution graph.
 * 2. Create.of() and KV:
 *    Creates two in-memory PCollections: a small city->country lookup and person->city records.
 * 3. View.asMap() and PCollectionView:
 *    Materializes a KV PCollection as an immutable Map view broadcast to every worker.
 * 4. ParDo, @SideInput, and .withSideInput():
 *    Injects the lookup Map alongside each main @Element to enrich records without a shuffle.
 */
public class ViewExample {
  /*
   * Materializes a city->country lookup table as a PCollectionView map, enriches each person
   * element with their country via a side input, logs the output, and runs the pipeline.
   */
  public static void main(String[] args) {
    // Parse command-line arguments into PipelineOptions and construct the Pipeline.
    PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
    Pipeline pipeline = Pipeline.create(options);

    // [START main_section]
    // Small lookup PCollection mapping city -> country.
    PCollection<KV<String, String>> citiesToCountries =
        pipeline.apply(
            "Cities and Countries",
            Create.of(
                KV.of("Beijing", "China"),
                KV.of("London", "United Kingdom"),
                KV.of("San Francisco", "United States"),
                KV.of("Singapore", "Singapore"),
                KV.of("Sydney", "Australia")));

    // View.asMap() materializes the PCollection into a PCollectionView so a ParDo can read it as a side input.
    PCollectionView<Map<String, String>> citiesToCountriesView =
        citiesToCountries.apply(View.asMap());

    // Main input PCollection of KV<person, city>.
    PCollection<KV<String, String>> persons =
        pipeline.apply(
            "Persons",
            Create.of(
                KV.of("Henry", "Singapore"),
                KV.of("Jane", "San Francisco"),
                KV.of("Lee", "Beijing"),
                KV.of("John", "Sydney"),
                KV.of("Alfred", "London")));

    // Enrich each person with their country by joining against the small lookup table via a side input.
    PCollection<KV<String, String>> output =
        persons.apply(
            ParDo.of(
                    new DoFn<KV<String, String>, KV<String, String>>() {
                      // @SideInput name must match the tag passed to .withSideInput(...) below.
                      @ProcessElement
                      public void processElement(
                          @Element KV<String, String> person,
                          @SideInput("citiesToCountries") Map<String, String> citiesToCountries,
                          OutputReceiver<KV<String, String>> out) {
                        String city = person.getValue();
                        String country = citiesToCountries.get(city);
                        if (country == null) {
                          country = "Unknown";
                        }
                        out.output(KV.of(person.getKey(), country));
                      }
                    })
                // Broadcast citiesToCountriesView to every worker processing elements of persons.
                .withSideInput("citiesToCountries", citiesToCountriesView));
    // [END main_section]

    // Log each enriched KV<person, country> pair.
    output.apply("Log", ParDo.of(new LogOutput<>("Output: ")));

    // Execute the pipeline.
    pipeline.run();
  }

  /*
   * Pass-through DoFn that logs each incoming element with a prefix and forwards it downstream.
   */
  // Pass-through DoFn that logs each element it receives.
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    // Invoked once per element; forwards it downstream unchanged.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
