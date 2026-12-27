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
/*
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// beam-playground:
//   name: splittable-dofn
//   description: Splittable DoFn example.
//   multifile: false
//   context_line: 48
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.io.range.OffsetRange;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.splittabledofn.RestrictionTracker;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/*
 * Purpose:
 * Demonstrates how to implement a Splittable DoFn (SDF) that partitions a single large text element into parallel word ranges.
 * Beginners learn how initial restrictions, splitting, RestrictionTracker, and restriction coders enable scalable work distribution.
 *
 * Apache Beam concepts used in this example:
 * 1. Splittable DoFn (SDF):
 *    A DoFn that splits an element's processing work into sub-ranges so runners can execute chunks in parallel.
 * 2. OffsetRange & RestrictionTracker:
 *    Tracks the [from, to) index range of work to process; tryClaim(i) coordinates safe parallel/dynamic splitting.
 * 3. @GetInitialRestriction, @SplitRestriction & @GetRestrictionCoder:
 *    Lifecycle methods defining the full range, how to partition it, and how to serialize OffsetRange across workers.
 * 4. Create.of() & KV:
 *    Creates an in-memory single-element PCollection and emits indexed (position, word) key-value pairs.
 * 5. ParDo:
 *    Runs both the Splittable DoFn and the logging DoFn over the PCollection.
 */
public class Task {


    public static void main(String[] args) {
        // Parse CLI args into PipelineOptions and construct the Pipeline DAG.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();

        Pipeline pipeline = Pipeline.create(options);

        // Create.of() produces a single large String element that the Splittable DoFn will partition into ranges.
        PCollection<String> input = pipeline.apply(Create.of("Lorem Ipsum is simply dummy text of the printing and typesetting industry. Lorem Ipsum has been the industry's standard dummy text ever since the 1500s, when an unknown printer took a galley of type and scrambled it to make a type specimen book. It has survived not only five centuries, but also the leap into electronic typesetting, remaining essentially unchanged. It was popularised in the 1960s with the release of Letraset sheets containing Lorem Ipsum passages, and more recently with desktop publishing software like Aldus PageMaker including versions of Lorem Ipsum."));


        // ParDo invokes SplitLinesFn as a Splittable DoFn (SDF), allowing runners to process word ranges in parallel.
        input
                .apply(ParDo.of(new SplitLinesFn()))
                .apply(ParDo.of(new LogOutput<>()));


        // Lazy execution: run() executes the DAG and waitUntilFinish() blocks until done.
        pipeline.run().waitUntilFinish();
    }


    /*
     * Splittable DoFn that splits a single input sentence into parallel OffsetRange chunks of words.
     * Input: "Lorem Ipsum ..." -> Output: KV<wordIndex, word> (e.g., KV(0, "Lorem"), KV(1, "Ipsum")).
     */
    // A Splittable DoFn (SDF) breaks a single input element into parallelizable work units ("restrictions").
    static class SplitLinesFn extends DoFn<String, KV<Long, String>> {
        private static final Integer batchSize = 5;

        // RestrictionTracker coordinates which positions in the OffsetRange this worker claims and processes.
        // Always stop immediately when tracker.tryClaim(i) returns false (e.g., if the runner dynamically split the range).
        @ProcessElement
        public void process(ProcessContext c, RestrictionTracker<OffsetRange, Long> tracker) {
            String[] words = c.element().split(" ");
            for (long i = tracker.currentRestriction().getFrom(); tracker.tryClaim(i); ++i) {
                c.output(KV.of(i, words[(int) i]));
            }
        }

        // @GetInitialRestriction defines the full work range for an element: [0, numberOfWords).
        @GetInitialRestriction
        public OffsetRange getInitialRestriction(@Element String e) {
            return new OffsetRange(0, e.split(" ").length);
        }

        // @GetRestrictionCoder tells Beam how to serialize OffsetRange restrictions across workers.
        @GetRestrictionCoder
        public Coder<OffsetRange> getRestrictionCoder() {
            return OffsetRange.Coder.of();
        }

        // @SplitRestriction splits the initial OffsetRange into smaller sub-ranges for parallel execution.
        @SplitRestriction
        public void splitRestriction(@Element String input, @Restriction OffsetRange restriction, OutputReceiver<OffsetRange> receiver) throws Exception {
            long start = restriction.getFrom();
            long size = restriction.getTo();
            long splitSizeBytes = size / batchSize;

            while (start < size) {
                long splitEnd = start + splitSizeBytes;
                if (splitEnd >= size) {
                    splitEnd = size;
                }
                receiver.output(new OffsetRange(start, splitEnd));
                start = splitEnd;
            }
        }
    }

    /*
     * Utility DoFn that logs each KV<index, word> pair with a configurable prefix.
     */
    // Static (serializable) DoFn that logs each KV<index, word> pair.
    static class LogOutput<T> extends DoFn<T, T> {

        private static final Logger LOG = LoggerFactory.getLogger(Task.class);

        private final String prefix;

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