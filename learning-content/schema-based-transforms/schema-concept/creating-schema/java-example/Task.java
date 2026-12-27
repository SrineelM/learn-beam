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
//   name: creating-schema
//   description: Creating schema example.
//   multifile: false
//   context_line: 124
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.io.Serializable;

/*
 * Purpose:
 * Demonstrates how to define Beam Schemas on nested Java POJOs using @DefaultSchema(JavaFieldSchema.class) and @SchemaCreate.
 * Beginners learn how Beam models structured records with nested fields and how a custom Coder serializes them across workers.
 *
 * Apache Beam concepts used in this example:
 * 1. @DefaultSchema(JavaFieldSchema.class):
 *    Instructs Beam to infer a Schema automatically from a class's public fields.
 * 2. @SchemaCreate:
 *    Marks the constructor Beam invokes when reconstructing a POJO instance from a Row.
 * 3. Coder:
 *    Defines how custom Java objects (User with nested Game) are encoded to and decoded from byte streams.
 * 4. TextIO, Sample & Flatten:
 *    Reads a bounded CSV file from Cloud Storage, samples 100 lines, and flattens the iterable into elements.
 * 5. DoFn & ParDo:
 *    Applies element-wise processing to parse CSV rows and log each User record.
 */
public class Task {
    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Schema-annotated POJO representing a single game score record.
     * Example: Game{userId='user1', score='12', gameId='gameA', date='2017-01-01'}
     */
    // @DefaultSchema lets Beam infer a Schema directly from this class's public fields
    // using JavaFieldSchema, avoiding manual Row conversion for simple POJOs.
    @DefaultSchema(JavaFieldSchema.class)
    public static class Game {
        public String userId;
        public Integer score;
        public String gameId;
        public String date;

        // @SchemaCreate marks the constructor Beam uses to instantiate Game from a Row.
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

    /*
     * Schema-annotated POJO representing a player and a nested Game record.
     */
    // User schema with a nested Game schema field
    @DefaultSchema(JavaFieldSchema.class)
    public static class User {
        public String userId;
        public String userName;

        public Game game;

        // Beam invokes this constructor when decoding a User from a schema Row.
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

    public static void main(String[] args) {
        // Parse pipeline options from CLI args and construct the pipeline graph.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        PCollection<User> fullStatistics = getProgressPCollection(pipeline);

        // Attach a custom Coder so Beam knows how to serialize/deserialize User across workers,
        // then log each element.
        fullStatistics
                .setCoder(CustomCoder.of())
                .apply("User", ParDo.of(new LogOutput<>("User statistics")));

        // Submit the pipeline graph for execution (transforms are lazy until this call).
        pipeline.run();
    }

    /*
     * Reads gaming CSV lines, takes a fixed 100-line sample, and extracts User objects.
     * Output: PCollection<User> (coder is attached in main()).
     */
    public static PCollection<User> getProgressPCollection(Pipeline pipeline) {
        // Read gaming CSV records and take a fixed 100-element sample for quick demonstration.
        PCollection<String> rides = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"));
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);
        // Flatten turns the single Iterable<String> produced by Sample back into individual elements.
        return rides.apply(sample).apply(Flatten.iterables()).apply(ParDo.of(new ExtractUserProgressFn()));
    }

    /*
     * Parses a CSV line into a User object with a nested Game object.
     * Input: "user1,Alice,12,gameA,2017-01-01" -> Output: User("user1", "Alice", Game(...)).
     */
    static class ExtractUserProgressFn extends DoFn<String, User> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            c.output(new User(items[0], items[1], new Game(items[0], Integer.valueOf(items[2]), items[3], items[4])));
        }
    }

    /*
     * Custom Coder<User> that serializes User and nested Game fields using ';' and ',' delimiters.
     */
    // Custom Coder<User> defines how User objects are written to and read from byte streams
    // when Beam shuffles, checkpoints, or transfers elements between workers.
    static class CustomCoder extends Coder<User> {
        private static final CustomCoder INSTANCE = new CustomCoder();

        public static CustomCoder of() {
            return INSTANCE;
        }

        @Override
        public void encode(User user, OutputStream outStream) throws IOException {
            // Serialize User and its nested Game fields into a delimited text line.
            String line = user.userId + "," + user.userName + ";" + user.game.score + "," + user.game.gameId + "," + user.game.date;
            outStream.write(line.getBytes());
        }

        @Override
        public User decode(InputStream inStream) throws IOException {
            // Use StreamUtils.getBytesWithoutClosing so Beam retains control of stream lifecycle.
            final String serializedDTOs = new String(StreamUtils.getBytesWithoutClosing(inStream));
            String[] params = serializedDTOs.split(";");
            String[] user = params[0].split(",");
            String[] game = params[1].split(",");
            return new User(user[0], user[1], new Game(user[0], Integer.valueOf(game[0]), game[1], game[2]));
        }

        @Override
        public List<? extends Coder<?>> getCoderArguments() {
            // This coder does not wrap any nested element coders.
            return Collections.emptyList();
        }

        @Override
        public void verifyDeterministic() {
            // Required for coders used as keys in grouping/shuffle operations.
        }
    }
    /*
     * Utility DoFn that logs each element with a configurable prefix.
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
