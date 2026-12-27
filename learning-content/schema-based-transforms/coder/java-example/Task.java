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
//   name: coder
//   description: Coder example.
//   multifile: false
//   context_line: 139
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaCreate;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.util.StreamUtils;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.Objects;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collections;
import java.util.List;
import java.io.Serializable;

/*
 * Purpose: Reads sample gaming CSV records into schema-annotated User/Game objects and
 * attaches a custom Coder<User> to serialize them explicitly across pipeline stages.
 *
 * Apache Beam concepts used in this example:
 * 1. @DefaultSchema(JavaFieldSchema.class) & @SchemaCreate:
 *    Automatically infers Beam Schemas from public fields and marks the construction method.
 * 2. TextIO.read(), Sample.fixedSizeGlobally(), Flatten.iterables():
 *    Reads a CSV file, samples 10 random lines as an Iterable, and unpacks them back into elements.
 * 3. ParDo & DoFn:
 *    Parses each CSV line into a nested User(Game) object.
 * 4. Custom Coder<T> & setCoder():
 *    Defines binary encode/decode logic for distributing custom Java objects between workers.
 */
public class Task {
    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    // @DefaultSchema(JavaFieldSchema.class) tells Beam to derive a Schema from public fields.
    @DefaultSchema(JavaFieldSchema.class)
    public static class Game {
        public String userId;
        public Integer score;
        public String gameId;
        public String date;

        // @SchemaCreate identifies the constructor Beam calls when reconstructing Game from a Row.
        @SchemaCreate
        public Game(String userId, Integer score, String gameId, String date) {
            this.userId = userId;
            this.score = score;
            this.gameId = gameId;
            this.date = date;
        }

        @Override
        public String toString() {
            return "Game{" +
                    "userId='" + userId + '\'' +
                    ", score='" + score + '\'' +
                    ", gameId='" + gameId + '\'' +
                    ", date='" + date + '\'' +
                    '}';
        }
    }

    // User schema containing a nested Game object
    @DefaultSchema(JavaFieldSchema.class)
    public static class User {
        public String userId;
        public String userName;

        public Game game;

        @SchemaCreate
        public User(String userId, String userName, Game game) {
            this.userId = userId;
            this.userName = userName;
            this.game = game;
        }

        @Override
        public String toString() {
            return "User{" +
                    "userId='" + userId + '\'' +
                    ", userName='" + userName + '\'' +
                    ", game=" + game +
                    '}';
        }
    }

    /*
     * Configures default PipelineOptions, builds a 10-element PCollection<User>,
     * registers CustomCoder, logs each element, and triggers lazy execution via pipeline.run().
     */
    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        PCollection<User> input = getProgressPCollection(pipeline);

        // Explicitly register CustomCoder so Beam uses our custom serialization logic for User.
        input
                .setCoder(CustomCoder.of())
                .apply("User", ParDo.of(new LogOutput<>("User row")));

        pipeline.run();
    }

    /*
     * Reads gaming_data.csv from GCS, takes a random sample of 10 lines, and parses them into Users.
     * Input: Pipeline. Output: PCollection<User>.
     */
    public static PCollection<User> getProgressPCollection(Pipeline pipeline) {
        // Read sample CSV data and keep 10 records, flattening the Iterable back to individual lines.
        PCollection<String> rides = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"));
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(10);
        return rides.apply(sample).apply(Flatten.iterables()).apply(ParDo.of(new ExtractGameStatisticsFn()));
    }

    /*
     * DoFn that splits a CSV line on commas and constructs a User with a nested Game object.
     * Input: String (CSV row). Output: User.
     */
    static class ExtractGameStatisticsFn extends DoFn<String, User> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            c.output(new User(items[0], items[1], new Game(items[0], Integer.valueOf(items[2]), items[3], items[4])));
        }
    }

    /*
     * Custom Coder that encodes User and nested Game fields into a delimited string byte stream
     * and decodes them back into a User instance. Uses a singleton INSTANCE to avoid extra allocations.
     */
    // Custom Coder<User> implements binary encode/decode for distributed serialization in Beam.
    // Using a singleton INSTANCE avoids allocating a new coder object repeatedly.
    static class CustomCoder extends Coder<User> {
        private static final CustomCoder INSTANCE = new CustomCoder();

        public static CustomCoder of() {
            return INSTANCE;
        }

        @Override
        public void encode(User user, OutputStream outStream) throws IOException {
            // Write User and nested Game fields separated by ',' and ';' delimiters.
            String line = user.userId + "," + user.userName + ";" + user.game.score + "," + user.game.gameId + "," + user.game.date;
            outStream.write(line.getBytes());
        }

        @Override
        public User decode(InputStream inStream) throws IOException {
            // Read bytes without closing the underlying stream owned by the Beam runner.
            final String serializedDTOs = new String(StreamUtils.getBytesWithoutClosing(inStream));
            String[] params = serializedDTOs.split(";");
            String[] user = params[0].split(",");
            String[] game = params[1].split(",");
            return new User(user[0], user[1], new Game(user[0], Integer.valueOf(game[0]), game[1], game[2]));
        }

        @Override
        public List<? extends Coder<?>> getCoderArguments() {
            // No component coders are delegated to.
            return Collections.emptyList();
        }

        @Override
        public void verifyDeterministic() {
            // Must throw NonDeterministicException if encoding is not deterministic for equal values.
        }
    }

    /*
     * Generic static DoFn that logs each incoming element with a configurable prefix.
     * Input: T (e.g., User). Output: none emitted (terminal logging sink).
     */
    static class LogOutput<T> extends DoFn<T, T> {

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
