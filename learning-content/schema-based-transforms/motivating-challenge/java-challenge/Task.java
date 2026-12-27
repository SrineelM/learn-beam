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
//   name: SchemaBasedChallenge
//   description: Schema Based Challenge example.
//   multifile: false
//   context_line: 137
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

/*
 * Purpose:
 * Provides starter code for a schema-based transforms challenge that loads User and Game PCollections from CSV data.
 * Beginners practice attaching Schemas, joining datasets on "userId", grouping/aggregating scores, and filtering results.
 *
 * Apache Beam concepts used in this example:
 * 1. @DefaultSchema(JavaFieldSchema.class) & @SchemaCreate:
 *    Annotations that let Beam infer a schema from public POJO fields and instantiate objects from Rows.
 * 2. Coder:
 *    Handles binary serialization/deserialization of custom User and Game types across workers.
 * 3. TextIO, Sample & Flatten:
 *    Reads a CSV dataset from Cloud Storage, samples a bounded subset, and flattens the iterable into elements.
 * 4. DoFn & ParDo:
 *    Applies element-wise Java logic to parse CSV rows and log elements for inspection.
 */
public class Task {
    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Schema-annotated POJO representing a single game score record.
     * Example: Game{userId='user1', score='12', gameId='gameA', date='2017-01-01'}
     */
    // @DefaultSchema(JavaFieldSchema.class) lets Beam infer a Schema from these public fields.
    // @SchemaCreate marks the constructor Beam calls when reconstructing a Game from a Row.
    @DefaultSchema(JavaFieldSchema.class)
    public static class Game {
        public String userId;
        public Integer score;
        public String gameId;
        public String date;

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
     * Schema-annotated POJO representing a player identity record.
     * Example: User{userId='user1', userName='Alice'}
     */
    // User schema
    @DefaultSchema(JavaFieldSchema.class)
    public static class User {

        public String userId;
        public String userName;

        @SchemaCreate
        public User(String userId, String userName) {
            this.userId = userId;
            this.userName = userName;
        }

        @Override
        public String toString() {
            return "User{" +
                    "userId='" + userId + '\'' +
                    ", userName='" + userName + '\'' +
                    '}';
        }
    }


    public static void main(String[] args) {
        // Parse CLI options and construct the pipeline (lazy until pipeline.run() is called).
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Starter code loads Users and Games as separate PCollections (each with a custom Coder).
        PCollection<User> userInfo = getUserPCollection(pipeline);
        PCollection<Game> gameInfo = getGamePCollection(pipeline);

        // TODO (Challenge goal):
        // 1. Define explicit Schemas for User and Game and attach them with setSchema(...).
        // 2. Join the two PCollections on their shared key field ("userId").
        // 3. Group the joined Rows by user ID and aggregate each user's total score.
        // 4. Filter to keep only users whose aggregated total score exceeds the threshold.
        // 5. Log the resulting Rows instead of (or in addition to) the raw inputs below.
        userInfo
                .apply("User", ParDo.of(new LogOutput<>("Users")));

        gameInfo
                .apply("Game", ParDo.of(new LogOutput<>("Games")));

        // Trigger pipeline execution.
        pipeline.run();
    }

    /*
     * Reads gaming CSV lines, takes a fixed 10-line sample, and extracts User records.
     * Output: PCollection<User> using UserCoder.
     */
    public static PCollection<User> getUserPCollection(Pipeline pipeline) {
        PCollection<String> rides = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"));
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(10);
        return rides.apply(sample).apply(Flatten.iterables()).apply(ParDo.of(new ExtractUserFn())).setCoder(UserCoder.of());
    }

    /*
     * Reads gaming CSV lines, takes a fixed 100-line sample, and extracts Game records.
     * Output: PCollection<Game> using GameCoder.
     */
    public static PCollection<Game> getGamePCollection(Pipeline pipeline) {
        PCollection<String> rides = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"));
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);
        return rides.apply(sample).apply(Flatten.iterables()).apply(ParDo.of(new ExtractUserProgressFn())).setCoder(GameCoder.of());
    }

    /*
     * Parses a CSV line into a User object.
     * Input: "user1,Alice,12,gameA,2017-01-01" -> Output: User("user1", "Alice").
     */
    static class ExtractUserFn extends DoFn<String, User> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            c.output(new User(items[0], items[1]));
        }
    }

    /*
     * Parses a CSV line into a Game object.
     * Input: "user1,Alice,12,gameA,2017-01-01" -> Output: Game("user1", 12, "gameA", "2017-01-01").
     */
    static class ExtractUserProgressFn extends DoFn<String, Game> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            c.output(new Game(items[0], Integer.valueOf(items[2]), items[3], items[4]));
        }
    }

    /*
     * Custom Coder<User> that serializes User objects as "userId,userName".
     */
    // Custom Coder<User> handles binary serialization of User records across workers.
    static class UserCoder extends Coder<Task.User> {
        private static final UserCoder INSTANCE = new UserCoder();

        public static UserCoder of() {
            return INSTANCE;
        }

        @Override
        public void encode(Task.User user, OutputStream outStream) throws IOException {
            String line = user.userId + "," + user.userName;
            outStream.write(line.getBytes());
        }

        @Override
        public Task.User decode(InputStream inStream) throws IOException {
            final String serializedDTOs = new String(StreamUtils.getBytesWithoutClosing(inStream));
            String[] params = serializedDTOs.split(",");
            return new Task.User(params[0], params[1]);
        }

        @Override
        public List<? extends Coder<?>> getCoderArguments() {
            return Collections.emptyList();
        }

        @Override
        public void verifyDeterministic() {
        }
    }


    /*
     * Custom Coder<Game> that serializes Game objects as "userId,score,gameId,date".
     */
    // Custom Coder<Game> handles binary serialization of Game records across workers.
    static class GameCoder extends Coder<Task.Game> {
        private static final GameCoder INSTANCE = new GameCoder();

        public static GameCoder of() {
            return INSTANCE;
        }

        @Override
        public void encode(Task.Game game, OutputStream outStream) throws IOException {
            String line = game.userId + "," + game.score + "," + game.gameId + "," + game.date;
            outStream.write(line.getBytes());
        }

        @Override
        public Task.Game decode(InputStream inStream) throws IOException {
            final String serializedDTOs = new String(StreamUtils.getBytesWithoutClosing(inStream));
            String[] params = serializedDTOs.split(",");
            return new Task.Game(params[0], Integer.valueOf(params[1]), params[2], params[3]);
        }

        @Override
        public List<? extends Coder<?>> getCoderArguments() {
            return Collections.emptyList();
        }

        @Override
        public void verifyDeterministic() {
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
