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
package org.apache.beam.examples.subprocess;

import java.util.ArrayList;
import java.util.List;
import org.apache.beam.examples.subprocess.configuration.SubProcessConfiguration;
import org.apache.beam.examples.subprocess.kernel.SubProcessCommandLineArgs;
import org.apache.beam.examples.subprocess.kernel.SubProcessCommandLineArgs.Command;
import org.apache.beam.examples.subprocess.kernel.SubProcessKernel;
import org.apache.beam.examples.subprocess.utils.CallingSubProcessUtils;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Runs a sample Beam pipeline that invokes an external C++ binary twice for each input element.
 * Beginners learn how to execute native subprocesses safely inside a ParDo DoFn using @Setup.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Parses custom command-line flags into SubProcessPipelineOptions and builds the graph.
 * 2. Create.of():
 *    Creates an in-memory bounded PCollection from a Java List of key/value pairs.
 * 3. ParDo and DoFn:
 *    Executes custom element-wise logic (launching a C++ subprocess) across distributed workers.
 * 4. @Setup lifecycle method:
 *    Runs once per worker instance before elements arrive to download and prepare the binary.
 * 5. @ProcessElement and OutputReceiver:
 *    Processes each KV element and emits subprocess results downstream.
 */
/** Please see the Readme.MD file for instructions to execute this pipeline. */
public class ExampleEchoPipeline {

  /*
   * Parses pipeline options, generates 10,000 sample KV elements, chains two EchoInputDoFn
   * transforms, and executes the pipeline.
   */
  public static void main(String[] args) throws Exception {

    // Read in the options for the pipeline
    SubProcessPipelineOptions options =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(SubProcessPipelineOptions.class);

    Pipeline p = Pipeline.create(options);

    // Setup the Configuration option used with all transforms
    SubProcessConfiguration configuration = options.getSubProcessConfiguration();

    // Create some sample data to be fed to our c++ Echo library
    List<KV<String, String>> sampleData = new ArrayList<>();
    for (int i = 0; i < 10000; i++) {
      String str = String.valueOf(i);
      sampleData.add(KV.of(str, str));
    }

    // Define the pipeline lazily: two sequential ParDo steps calling different native binaries.
    p.apply(Create.of(sampleData))
        .apply("Echo inputs round 1", ParDo.of(new EchoInputDoFn(configuration, "Echo")))
        .apply("Echo inputs round 2", ParDo.of(new EchoInputDoFn(configuration, "EchoAgain")));

    // Trigger execution on the configured Beam runner.
    p.run();
  }

  /*
   * DoFn that downloads a native executable during @Setup and invokes it for each KV element.
   *
   * Input:  KV<String, String> whose value is passed as command-line arg 0 to the binary.
   * Output: KV<String, String> pairing the original key with each line printed to the result file.
   */
  /** Simple DoFn that echos the element, used as an example of running a C++ library. */
  @SuppressWarnings("serial")
  public static class EchoInputDoFn extends DoFn<KV<String, String>, KV<String, String>> {

    private static final Logger LOG = LoggerFactory.getLogger(EchoInputDoFn.class);

    private SubProcessConfiguration configuration;
    private String binaryName;

    public EchoInputDoFn(SubProcessConfiguration configuration, String binary) {
      // Pass in configuration information the name of the filename of the sub-process and the level
      // of concurrency
      this.configuration = configuration;
      this.binaryName = binary;
    }

    // @Setup runs once per worker instance to download the native binary from GCS and chmod +x.
    @Setup
    public void setUp() throws Exception {
      CallingSubProcessUtils.setUp(configuration, binaryName);
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, String> element, OutputReceiver<KV<String, String>> receiver)
        throws Exception {
      try {
        // Our Library takes a single command in position 0 which it will echo back in the result
        SubProcessCommandLineArgs commands = new SubProcessCommandLineArgs();
        Command command = new Command(0, String.valueOf(element.getValue()));
        commands.putCommand(command);

        // The ProcessingKernel manages OS process launch, timeout, I/O files, and concurrency limits.
        SubProcessKernel kernel = new SubProcessKernel(configuration, binaryName);

        // Execute the external C++ binary and read back lines written to its result file.
        List<String> results = kernel.exec(commands);
        for (String s : results) {
          receiver.output(KV.of(element.getKey(), s));
        }
      } catch (Exception ex) {
        LOG.error("Error processing element ", ex);
        throw ex;
      }
    }
  }
}
