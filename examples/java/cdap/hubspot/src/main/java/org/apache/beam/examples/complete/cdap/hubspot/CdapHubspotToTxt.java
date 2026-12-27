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
package org.apache.beam.examples.complete.cdap.hubspot;

import com.google.gson.JsonElement;
import java.util.Map;
import org.apache.beam.examples.complete.cdap.hubspot.options.CdapHubspotSourceOptions;
import org.apache.beam.examples.complete.cdap.hubspot.transforms.FormatInputTransform;
import org.apache.beam.examples.complete.cdap.hubspot.utils.PluginConfigOptionsConverter;
import org.apache.beam.examples.complete.cdap.utils.JsonElementCoder;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.hadoop.WritableCoder;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.MapValues;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.hadoop.io.NullWritable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The {@link CdapHubspotToTxt} pipeline is a batch pipeline which ingests data in JSON format from
 * CDAP Hubspot, and outputs the resulting records to .txt file. Hubspot parameters and output .txt
 * file path are specified by the user as template parameters. <br>
 *
 * <p><b>Example Usage</b>
 *
 * <pre>
 * # Gradle preparation
 *
 * To run this example your {@code build.gradle} file should contain the following task
 * to execute the pipeline:
 * {@code
 * task executeCdap (type:JavaExec) {
 *     mainClass = System.getProperty("mainClass")
 *     classpath = sourceSets.main.runtimeClasspath
 *     systemProperties System.getProperties()
 *     args System.getProperty("exec.args", "").split()
 * }
 * }
 *
 * This task allows to run the pipeline via the following command:
 * {@code
 * gradle clean executeCdap -DmainClass=org.apache.beam.examples.complete.cdap.hubspot.CdapHubspotToTxt \
 *      -Dexec.args="--<argument>=<value> --<argument>=<value>"
 * }
 *
 * # Running the pipeline
 * To execute this pipeline, specify the parameters in the following format:
 * {@code
 * --authToken=your-private-app-access-token \
 * --referenceName=your-reference-name \
 * --objectType=Contacts \
 * --outputTxtFilePathPrefix=your-path-to-output-folder-with-filename-prefix
 * }
 *
 * By default this will run the pipeline locally with the DirectRunner. To change the runner, specify:
 * {@code
 * --runner=YOUR_SELECTED_RUNNER
 * }
 * </pre>
 */
/*
 * Purpose:
 * Batch Apache Beam pipeline that reads HubSpot records via CDAP HubspotBatchSource and writes
 * them as JSON strings to sharded text files. Beginners learn how to register custom Coders,
 * transform KV values with MapValues, drop keys with Values, and write bounded output with TextIO.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    PipelineOptionsFactory parses and validates CLI flags before creating the batch Pipeline graph.
 * 2. CoderRegistry and custom Coders:
 *    Registers JsonElementCoder for Gson's JsonElement, which has no built-in Beam Coder.
 * 3. CdapIO (bounded batch read):
 *    Produces a bounded PCollection<KV<NullWritable, JsonElement>> from HubspotBatchSource.
 * 4. MapValues and TypeDescriptors:
 *    Converts each JsonElement value to a String (defaulting null to "{}") without modifying keys.
 * 5. Values PTransform and TextIO.write():
 *    Extracts only the JSON string values and writes them to sharded .txt files.
 */
public class CdapHubspotToTxt {

  /* Logger for class.*/
  private static final Logger LOG = LoggerFactory.getLogger(CdapHubspotToTxt.class);

  /**
   * Main entry point for pipeline execution.
   *
   * @param args Command line arguments to the pipeline.
   */
  /*
   * Parses CLI arguments into CdapHubspotSourceOptions, creates the Pipeline,
   * and delegates graph construction and execution to run().
   */
  public static void main(String[] args) {
    // Parse CLI flags into a validated PipelineOptions interface for batch HubSpot reads.
    CdapHubspotSourceOptions options =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(CdapHubspotSourceOptions.class);

    // Create the Beam Pipeline graph configured with the parsed options.
    Pipeline pipeline = Pipeline.create(options);
    run(pipeline, options);
  }

  /**
   * Runs a pipeline which reads records from CDAP Hubspot and writes it to .txt file.
   *
   * @param options arguments to the pipeline
   */
  /*
   * Builds and executes the batch HubSpot-to-text pipeline.
   * Input: Pipeline and validated CdapHubspotSourceOptions.
   * Output: PipelineResult handle (PCollection<KV<NullWritable, JsonElement>> -> PCollection<String> -> .txt files).
   */
  public static PipelineResult run(Pipeline pipeline, CdapHubspotSourceOptions options) {
    // Convert Beam PipelineOptions into the key-value map needed to build the CDAP plugin config.
    Map<String, Object> paramsMap = PluginConfigOptionsConverter.hubspotOptionsToParamsMap(options);
    LOG.info("Starting Cdap-Hubspot-to-txt pipeline with parameters: {}", paramsMap);

    /*
     * Steps:
     *  1) Read messages in from Cdap Hubspot
     *  2) Extract values only
     *  3) Write successful records to .txt file
     */
    // Register a custom Beam Coder for Gson's JsonElement since Beam has no built-in coder for it.
    pipeline.getCoderRegistry().registerCoderForClass(JsonElement.class, JsonElementCoder.of());

    pipeline
        // Read a bounded (batch) PCollection<KV<NullWritable, JsonElement>> from HubSpot via CdapIO.
        .apply("readFromCdapHubspot", FormatInputTransform.readFromCdapHubspot(paramsMap))
        // Explicitly set the KV coder for nullable Hadoop NullWritable keys and JSON values.
        .setCoder(
            KvCoder.of(
                NullableCoder.of(WritableCoder.of(NullWritable.class)), JsonElementCoder.of()))
        // Convert each JSON value to its string representation, falling back to "{}" for nulls.
        .apply(
            MapValues.into(TypeDescriptors.strings())
                .via(
                    jsonElement -> {
                      if (jsonElement == null) {
                        return "{}";
                      }
                      return jsonElement.toString();
                    }))
        // Re-specify the KV coder after MapValues changes the value type to String.
        .setCoder(
            KvCoder.of(
                NullableCoder.of(WritableCoder.of(NullWritable.class)), StringUtf8Coder.of()))
        // Discard the unused NullWritable keys, leaving a PCollection<String>.
        .apply(Values.create())
        // Write the bounded collection of JSON strings to sharded text files.
        .apply("writeToTxt", TextIO.write().to(options.getOutputTxtFilePathPrefix()));

    // Execute the pipeline graph on the configured Beam Runner.
    return pipeline.run();
  }
}
