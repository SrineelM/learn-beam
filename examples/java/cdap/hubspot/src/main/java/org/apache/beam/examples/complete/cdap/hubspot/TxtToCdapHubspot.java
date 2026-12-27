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

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import java.util.Map;
import org.apache.beam.examples.complete.cdap.hubspot.options.CdapHubspotSinkOptions;
import org.apache.beam.examples.complete.cdap.hubspot.transforms.FormatOutputTransform;
import org.apache.beam.examples.complete.cdap.hubspot.utils.PluginConfigOptionsConverter;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.hadoop.io.NullWritable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The {@link TxtToCdapHubspot} pipeline is a batch pipeline which ingests data in JSON format from
 * .txt file, and outputs the resulting records to Hubspot. Hubspot parameters and input .txt file
 * path are specified by the user as template parameters. <br>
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
 * gradle clean executeCdap -DmainClass=org.apache.beam.examples.complete.cdap.hubspot.TxtToCdapHubspot \
 *      -Dexec.args="--<argument>=<value> --<argument>=<value>"
 * }
 *
 * # Running the pipeline
 * To execute this pipeline, specify the parameters in the following format:
 * {@code
 * --authToken=your-private-app-access-token \
 * --referenceName=your-reference-name \
 * --objectType=your-object-type \
 * --inputTxtFilePath=your-path-to-input-file \
 * --locksDirPath=your-path-to-locks-dir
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
 * Batch Apache Beam pipeline that reads JSON lines from a text file and writes them to HubSpot
 * via CDAP HubspotBatchSink. Beginners learn how to read bounded files with TextIO, wrap values
 * into KV pairs with MapElements and TypeDescriptor, and write to an external system via CdapIO.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Validates CLI flags for input path, HubSpot credentials, and the Hadoop locks directory.
 * 2. TextIO.read():
 *    Reads a bounded PCollection<String> of JSON lines from the configured input file path.
 * 3. MapElements and TypeDescriptor:
 *    Transforms each String into KV<NullWritable, String>; TypeDescriptor preserves generics past type erasure.
 * 4. CdapIO (bounded batch write):
 *    Writes key-value records to HubspotBatchSink using a locks directory for parallel coordination.
 */
public class TxtToCdapHubspot {

  /* Logger for class.*/
  private static final Logger LOG = LoggerFactory.getLogger(TxtToCdapHubspot.class);

  /**
   * Main entry point for pipeline execution.
   *
   * @param args Command line arguments to the pipeline.
   */
  /*
   * Parses CLI arguments into CdapHubspotSinkOptions, verifies locksDirPath is present,
   * creates the Pipeline, and invokes run().
   */
  public static void main(String[] args) {
    // Parse CLI flags into a validated PipelineOptions interface for the HubSpot sink pipeline.
    CdapHubspotSinkOptions options =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(CdapHubspotSinkOptions.class);

    // Fail fast if the directory used by CDAP/Hadoop write synchronization locks is missing.
    checkStateNotNull(options.getLocksDirPath(), "locksDirPath can not be null!");

    // Create the Beam Pipeline graph configured with the parsed options.
    Pipeline pipeline = Pipeline.create(options);
    run(pipeline, options);
  }

  /**
   * Runs a pipeline which reads records from .txt file and writes it to CDAP Hubspot.
   *
   * @param options arguments to the pipeline
   */
  /*
   * Builds and executes the batch text-to-HubSpot pipeline.
   * Input: Pipeline and validated CdapHubspotSinkOptions.
   * Output: PipelineResult handle (PCollection<String> -> PCollection<KV<NullWritable, String>> -> HubSpot sink).
   */
  public static PipelineResult run(Pipeline pipeline, CdapHubspotSinkOptions options) {
    // Convert Beam PipelineOptions into the parameter map required by CDAP's ConfigWrapper.
    Map<String, Object> paramsMap = PluginConfigOptionsConverter.hubspotOptionsToParamsMap(options);
    LOG.info("Starting Txt-to-Cdap-Hubspot pipeline with parameters: {}", paramsMap);

    /*
     * Steps:
     *  1) Read messages in from .txt file
     *  2) Map to KV
     *  3) Write successful records to Cdap Hubspot
     */

    pipeline
        // Read JSON lines from the input text file into a bounded PCollection<String>.
        .apply("readFromTxt", TextIO.read().from(options.getInputTxtFilePath()))
        // Wrap each record in KV<NullWritable, String>; CdapIO.Write expects key-value pairs.
        // The anonymous TypeDescriptor subclass preserves generic types past Java type erasure.
        .apply(
            MapElements.into(new TypeDescriptor<KV<NullWritable, String>>() {})
                .via(json -> KV.of(NullWritable.get(), json)))
        // Write the key-value pairs to HubSpot via CDAP's batch sink plugin.
        .apply(
            "writeToCdapHubspot",
            FormatOutputTransform.writeToCdapHubspot(paramsMap, options.getLocksDirPath()));

    // Execute the pipeline graph on the configured Beam Runner.
    return pipeline.run();
  }
}
