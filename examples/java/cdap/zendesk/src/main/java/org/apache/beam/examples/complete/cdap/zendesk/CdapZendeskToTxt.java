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
package org.apache.beam.examples.complete.cdap.zendesk;

import static org.apache.beam.examples.complete.cdap.zendesk.transforms.FormatInputTransform.readFromCdapZendesk;

import io.cdap.cdap.api.data.format.StructuredRecord;
import java.util.Map;
import org.apache.beam.examples.complete.cdap.utils.StructuredRecordUtils;
import org.apache.beam.examples.complete.cdap.zendesk.options.CdapZendeskOptions;
import org.apache.beam.examples.complete.cdap.zendesk.utils.PluginConfigOptionsConverter;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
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
 * The {@link CdapZendeskToTxt} pipeline is a batch pipeline which ingests data in JSON format from
 * CDAP Zendesk, and outputs the resulting records to .txt file. Zendesk parameters and output txt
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
 * gradle clean executeCdap -DmainClass=org.apache.beam.examples.complete.cdap.zendesk.CdapZendeskToTxt \
 *      -Dexec.args="--<argument>=<value> --<argument>=<value>"
 * }
 *
 * # Running the pipeline
 * To execute this pipeline, specify the parameters in the following format:
 * {@code
 * --zendeskBaseUrl=your-url \
 * --adminEmail=your-email \
 * --apiToken=your-token \
 * --objectsToPull=Groups \
 * --referenceName=your-reference-name \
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
 *   Defines a batch Apache Beam pipeline that reads records from Zendesk via CdapIO and writes JSON lines to text files.
 *   Beginners learn how to wire PipelineOptions, explicit Coders, MapValues/Values, and TextIO into a complete job.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineResult:
 *    Pipeline builds the lazy execution graph; pipeline.run() submits it and returns a result handle.
 * 2. PipelineOptionsFactory:
 *    Parses and validates command-line flags into a typed CdapZendeskOptions interface.
 * 3. CdapIO & Explicit Coders:
 *    Reads KV<NullWritable, StructuredRecord> records and assigns KvCoder/NullableCoder/WritableCoder/SerializableCoder.
 * 4. MapValues & Values:
 *    Transforms each KV value into a JSON String and then strips the dummy NullWritable keys.
 * 5. TextIO.write():
 *    Writes the resulting PCollection<String> to sharded .txt files at the configured output prefix.
 */
public class CdapZendeskToTxt {

  /* Logger for class.*/
  private static final Logger LOG = LoggerFactory.getLogger(CdapZendeskToTxt.class);

  /* Entry point that parses CLI flags into CdapZendeskOptions, creates the Pipeline, and invokes run(). */
  /**
   * Main entry point for pipeline execution.
   *
   * @param args Command line arguments to the pipeline.
   */
  public static void main(String[] args) {
    // Parse CLI flags, validate @Validation.Required options, and bind them to CdapZendeskOptions.
    CdapZendeskOptions options =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(CdapZendeskOptions.class);

    // Create the pipeline
    Pipeline pipeline = Pipeline.create(options);
    run(pipeline, options);
  }

  /* Builds and executes the Zendesk-to-text pipeline: read -> JSON format -> drop keys -> write .txt files. */
  /**
   * Runs a pipeline which reads message from CDAP and writes it to .txt file.
   *
   * @param options arguments to the pipeline
   */
  public static PipelineResult run(Pipeline pipeline, CdapZendeskOptions options) {
    // Translate Beam PipelineOptions into the key/value map expected by CDAP's ConfigWrapper.
    Map<String, Object> pluginConfigParams =
        PluginConfigOptionsConverter.zendeskOptionsToParamsMap(options);
    LOG.info("Starting Cdap-Zendesk-To-Txt pipeline with parameters: {}", pluginConfigParams);

    /*
     * Steps:
     *  1) Read messages in from Cdap Zendesk
     *  2) Extract values only
     *  3) Write successful records to .txt file
     */

    pipeline
        // Step 1: Read batch records from Zendesk as KV<NullWritable, StructuredRecord> via CdapIO.
        .apply("readFromCdapZendesk", readFromCdapZendesk(pluginConfigParams))
        // Explicitly register a coder for Hadoop NullWritable (nullable) keys and Serializable StructuredRecord values.
        .setCoder(
            KvCoder.of(
                NullableCoder.of(WritableCoder.of(NullWritable.class)),
                SerializableCoder.of(StructuredRecord.class)))
        // Step 2: Convert each StructuredRecord value to a JSON string while leaving the dummy key intact.
        .apply(
            MapValues.into(TypeDescriptors.strings())
                .via(StructuredRecordUtils::structuredRecordToString))
        // Update the coder to reflect the new KV<NullWritable, String> element type.
        .setCoder(
            KvCoder.of(
                NullableCoder.of(WritableCoder.of(NullWritable.class)), StringUtf8Coder.of()))
        // Drop the NullWritable placeholder keys so only JSON strings flow to TextIO.
        .apply(Values.create())
        // Step 3: Write the resulting JSON strings to sharded .txt files at the configured prefix.
        .apply("writeToTxt", TextIO.write().to(options.getOutputTxtFilePathPrefix()));

    // Trigger execution on the configured runner (DirectRunner by default) and return its PipelineResult handle.
    return pipeline.run();
  }
}
