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
package org.apache.beam.examples.complete.cdap.salesforce;

import java.util.Map;
import org.apache.beam.examples.complete.cdap.salesforce.options.CdapSalesforceStreamingSourceOptions;
import org.apache.beam.examples.complete.cdap.salesforce.transforms.FormatInputTransform;
import org.apache.beam.examples.complete.cdap.salesforce.utils.PluginConfigOptionsConverter;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.hadoop.WritableCoder;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.transforms.windowing.AfterProcessingTime;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.hadoop.io.NullWritable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The {@link CdapSalesforceStreamingToTxt} pipeline is a streaming pipeline which ingests data in
 * JSON format from CDAP Salesforce, and outputs the resulting records to .txt file. Salesforce
 * parameters and output .txt file path are specified by the user as template parameters. <br>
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
 * gradle clean executeCdap -DmainClass=org.apache.beam.examples.complete.cdap.salesforce.CdapSalesforceStreamingToTxt \
 *      -Dexec.args="--<argument>=<value> --<argument>=<value>"
 * }
 *
 * # Running the pipeline
 * To execute this pipeline, specify the parameters in the following format:
 * {@code
 * --username=your-user-name\
 * --password=your-password \
 * --securityToken=your-token \
 * --consumerKey=your-key \
 * --consumerSecret=your-secret \
 * --loginUrl=your-login-url \
 * --sObjectName=object-name \
 * --pushTopicName=your-push-topic-name \
 * --referenceName=your-reference-name \
 * --outputTxtFilePathPrefix=your-path-to-output-folder-with-filename-prefix \
 * --pullFrequencySec=1 \
 * --startOffset=0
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
 * Streaming Apache Beam pipeline that reads Salesforce events via CDAP SalesforceStreamingSource
 * and writes JSON payloads to windowed text files. Beginners learn how to pair unbounded CdapIO
 * reads with explicit Coders, processing-time GlobalWindows triggers, and windowed TextIO writes.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    PipelineOptionsFactory parses and validates CLI flags before Pipeline.create builds the graph.
 * 2. CdapIO (unbounded streaming read):
 *    Reads an unbounded PCollection<KV<NullWritable, String>> from a CDAP streaming plugin.
 * 3. Coders (KvCoder, NullableCoder, WritableCoder, StringUtf8Coder):
 *    Explicitly define how keys and values are serialized across distributed workers.
 * 4. Windowing and Triggering (GlobalWindows, AfterProcessingTime, Repeatedly):
 *    Required for streaming TextIO writes so unbounded data emits periodic panes and discards old state.
 * 5. Values PTransform and TextIO.write():
 *    Drops placeholder keys and writes one sharded output file per triggered pane.
 */
public class CdapSalesforceStreamingToTxt {

  /* Logger for class.*/
  private static final Logger LOG = LoggerFactory.getLogger(CdapSalesforceStreamingToTxt.class);

  /**
   * Main entry point for pipeline execution.
   *
   * @param args Command line arguments to the pipeline.
   */
  /*
   * Parses CLI arguments into CdapSalesforceStreamingSourceOptions, creates the Pipeline,
   * and delegates graph construction and execution to run().
   */
  public static void main(String[] args) {
    // Parse CLI flags into a strongly typed PipelineOptions proxy and validate @Required fields.
    CdapSalesforceStreamingSourceOptions options =
        PipelineOptionsFactory.fromArgs(args)
            .withValidation()
            .as(CdapSalesforceStreamingSourceOptions.class);

    // Create the Beam Pipeline graph configured with the parsed options.
    Pipeline pipeline = Pipeline.create(options);
    run(pipeline, options);
  }

  /**
   * Runs a pipeline which reads records from CDAP Salesforce and writes them to .txt file.
   *
   * @param options arguments to the pipeline
   */
  /*
   * Builds and executes the streaming Salesforce-to-text pipeline.
   * Input: Pipeline and validated CdapSalesforceStreamingSourceOptions.
   * Output: PipelineResult handle for the submitted job (unbounded PCollection<KV<NullWritable, String>> -> PCollection<String> -> .txt files).
   */
  public static PipelineResult run(
      Pipeline pipeline, CdapSalesforceStreamingSourceOptions options) {
    // Translate Beam PipelineOptions into the raw parameter map expected by CDAP's ConfigWrapper.
    Map<String, Object> paramsMap =
        PluginConfigOptionsConverter.salesforceStreamingSourceOptionsToParamsMap(options);
    LOG.info("Starting Cdap-Salesforce-streaming-to-txt pipeline with parameters: {}", paramsMap);

    /*
     * Steps:
     *  1) Read messages in from Cdap Salesforce
     *  2) Extract values only
     *  3) Write successful records to .txt file
     */

    pipeline
        // Read an unbounded (streaming) PCollection<KV<NullWritable, String>> from Salesforce via CdapIO.
        .apply(
            "readFromCdapSalesforceStreaming",
            FormatInputTransform.readFromCdapSalesforceStreaming(
                paramsMap, options.getPullFrequencySec(), options.getStartOffset()))
        // Explicitly register a Coder for nullable Hadoop NullWritable keys and UTF-8 JSON values.
        .setCoder(
            KvCoder.of(
                NullableCoder.of(WritableCoder.of(NullWritable.class)), StringUtf8Coder.of()))
        // Streaming TextIO requires windowing/triggering; GlobalWindows with a processing-time
        // trigger emits panes as events arrive and discards prior panes to avoid re-emitting.
        .apply(
            "globalwindow",
            Window.<KV<NullWritable, String>>into(new GlobalWindows())
                .triggering(Repeatedly.forever(AfterProcessingTime.pastFirstElementInPane()))
                .discardingFiredPanes())
        // Drop the placeholder NullWritable key and keep only the JSON event payload string.
        .apply(Values.create())
        // Write one file shard per triggered pane using windowed writes for unbounded input.
        .apply(
            "writeToTxt",
            TextIO.write()
                .withWindowedWrites()
                .withNumShards(1)
                .to(options.getOutputTxtFilePathPrefix()));

    // Submit the pipeline graph to the configured Beam Runner (DirectRunner by default).
    return pipeline.run();
  }
}
