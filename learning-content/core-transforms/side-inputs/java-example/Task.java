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
//   name: side-inputs
//   description: Side-inputs example.
//   multifile: false
//   context_line: 44
//   categories:
//     - Quickstart
//   complexity: MEDIUM
//   tags:
//     - hellobeam

import java.io.Serializable;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.transforms.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Demonstrates how to enrich a main PCollection of Person objects with a lookup Map passed as a side input.
 * Beginners learn to materialize a PCollectionView via View.asMap(), attach it with .withSideInputs(), and read it in a DoFn.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Configures runner options and builds the directed acyclic graph (DAG) of transforms.
 * 2. Create:
 *    Creates bounded in-memory PCollections for the city-to-country table and the Person records.
 * 3. KV:
 *    Key-value pairs representing (city, country) entries required by View.asMap().
 * 4. PCollectionView and View.asMap():
 *    Materializes a small PCollection<KV<K, V>> as an immutable Map side input accessible on every worker.
 * 5. ParDo, DoFn, and .withSideInputs():
 *    Registers the side input view and reads it inside @ProcessElement using ProcessContext.sideInput().
 * 6. Serializable Custom Types:
 *    Person implements Serializable so Beam can encode and transmit instances across workers.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Builds and runs the Beam pipeline: builds a city-to-country side input map, enriches Person elements
     * with their corresponding country, and logs the enriched records.
     */
    public static void main(String[] args) {
        // Parse command-line arguments and construct the Pipeline graph
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create a small lookup PCollection of (city, country) pairs
        PCollection<KV<String, String>> citiesToCountries =
                pipeline.apply("Cities and Countries",
                        Create.of(
                                KV.of("Beijing", "China"),
                                KV.of("London", "United Kingdom"),
                                KV.of("San Francisco", "United States"),
                                KV.of("Singapore", "Singapore"),
                                KV.of("Sydney", "Australia")
                        ));

        // Materialize the lookup PCollection as a Map side input view
        PCollectionView<Map<String, String>> citiesToCountriesView =
                createView(citiesToCountries);

        // Create the main PCollection of Person records (initially without country populated)
        PCollection<Person> persons =
                pipeline.apply("Persons",
                        Create.of(
                                new Person("Henry", "Singapore"),
                                new Person("Jane", "San Francisco"),
                                new Person("Lee", "Beijing"),
                                new Person("John", "Sydney"),
                                new Person("Alfred", "London")
                        ));

        // Enrich each Person with their country from the side input map
        PCollection<Person> output = applyTransform(persons, citiesToCountriesView);

        // Log each enriched Person record
        output.apply("Log", ParDo.of(new LogOutput<Person>()));

        // Execute the pipeline graph (lazy evaluation runs here)
        pipeline.run();
    }

    /*
     * Converts a PCollection<KV<String, String>> into an immutable Map side input view.
     */
    // View.asMap() materializes a PCollection<KV<K, V>> as a read-only Map side input (PCollectionView)
    static PCollectionView<Map<String, String>> createView(
            PCollection<KV<String, String>> citiesToCountries) {

        return citiesToCountries.apply(View.asMap());
    }


    /*
     * Joins each Person with the city-to-country side input Map to produce a new Person with country filled in.
     * Input:  Person("Henry", "Singapore") + Map{"Singapore": "Singapore", ...}
     * Output: Person("Henry", "Singapore", "Singapore")
     */
    static PCollection<Person> applyTransform(
            PCollection<Person> persons, PCollectionView<Map<String, String>> citiesToCountriesView) {

        return persons.apply(ParDo.of(new DoFn<Person, Person>() {

            // Access the materialized side input via context.sideInput(...) inside @ProcessElement
            @ProcessElement
            public void processElement(@Element Person person, OutputReceiver<Person> out,
                                       ProcessContext context) {
                Map<String, String> citiesToCountries = context.sideInput(citiesToCountriesView);
                String city = person.getCity();
                String country = citiesToCountries.get(city);

                out.output(new Person(person.getName(), city, country));
            }

        // Register every side input used by this DoFn via .withSideInputs(...)
        }).withSideInputs(citiesToCountriesView));
    }

    // Custom element types passed through a PCollection must be Serializable for distributed execution
    static class Person implements Serializable {

        private String name;
        private String city;
        private String country;

        public Person(String name, String city) {
            this.name = name;
            this.city = city;
        }

        public Person(String name, String city, String country) {
            this.name = name;
            this.city = city;
            this.country = country;
        }

        public String getName() {
            return name;
        }

        public String getCity() {
            return city;
        }

        public String getCountry() {
            return country;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;

            Person person = (Person) o;

            return Objects.equals(name, person.name) &&
                    Objects.equals(city, person.city) &&
                    Objects.equals(country, person.country);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, city, country);
        }

        @Override
        public String toString() {
            return "Person{" +
                    "name='" + name + '\'' +
                    ", city='" + city + '\'' +
                    ", country='" + country + '\'' +
                    '}';
        }

    }


    /*
     * Helper DoFn that logs each element it receives via SLF4J.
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