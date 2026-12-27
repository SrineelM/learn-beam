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
//   name: join
//   description: Join example.
//   multifile: false
//   context_line: 129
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
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaCreate;
import org.apache.beam.sdk.schemas.transforms.Join;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.util.StreamUtils;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collections;
import java.util.List;

/*
 * Purpose:
 * Demonstrates how to join two schema-aware PCollections on a shared field ("userId") using Join.innerJoin.
 * Beginners learn how to attach explicit Beam Schemas to custom Java POJOs and combine related datasets into nested Rows.
 *
 * Apache Beam concepts used in this example:
 * 1. Schema & Row:
 *    A Schema describes named, typed fields for elements, enabling field-based transforms over Row values.
 * 2. @DefaultSchema(JavaFieldSchema.class) & @SchemaCreate:
 *    Annotations that let Beam infer a schema from public fields and construct POJOs from Rows.
 * 3. Join.innerJoin(...).using(...):
 *    A schema-based transform that performs a SQL-style inner join on matching field names across two PCollections.
 * 4. Coder:
 *    Defines binary serialization/deserialization so Beam can pass custom Java types between workers.
 * 5. TextIO, Sample & Flatten:
 *    Reads a CSV file from Cloud Storage, takes a bounded sample of lines, and flattens the iterable back into elements.
 * 6. DoFn & ParDo:
 *    Applies element-wise Java logic to parse CSV lines and log output Rows.
 */
public class Task {
    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Schema-annotated POJO representing a single game score record.
     * Example: Game{userId='user1', score='12', gameId='gameA', date='2017-01-01'}
     */
    // @DefaultSchema(JavaFieldSchema.class) lets Beam infer a Schema from public fields.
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
            return "Game{" + "userId='" + userId + '\'' + ", score='" + score + '\'' + ", gameId='" + gameId + '\'' + ", date='" + date + '\'' + '}';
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
            return "User{" + "userId='" + userId + '\'' + ", userName='" + userName + '\'' + '}';
        }
    }


    public static void main(String[] args) {
        // Parse CLI options and build the pipeline graph (transforms execute lazily on pipeline.run()).
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Define separate Schemas for the two PCollections we will join on "userId".
        Schema userSchema = Schema.builder()
                .addStringField("userId")
                .addStringField("userName")
                .build();

        Schema gameSchema = Schema.builder()
                .addStringField("userId")
                .addInt32Field("score")
                .addStringField("gameId")
                .addStringField("date")
                .build();

        // Attach schemas and User/Game <-> Row converters to both PCollections.
        PCollection<User> userInfo = getUserPCollection(pipeline).setSchema(userSchema, TypeDescriptor.of(User.class), input -> {
            User user = input;
            return Row.withSchema(userSchema).addValues(user.userId, user.userName).build();
        }, input -> new User(input.getString(0), input.getString(1)));

        PCollection<Game> gameInfo = getGamePCollection(pipeline).setSchema(gameSchema, TypeDescriptor.of(Game.class), row -> {
            Game game = row;
            return Row.withSchema(gameSchema).addValues(game.userId, game.score, game.gameId, game.date).build();
        }, row -> new Game(row.getString(0), row.getInt32(1), row.getString(2), row.getString(3)));

        // Perform a SQL-style inner join on the shared "userId" field.
        // Each output Row contains nested "lhs" (User) and "rhs" (Game) rows.
        PCollection<Row> pCollection = userInfo.apply(Join.<User, Game>innerJoin(gameInfo).using("userId"));

        // Log each joined Row ("lhs" holds the User fields, "rhs" holds the Game fields).
        pCollection.apply("User flatten row", ParDo.of(new LogOutput<>("Flattened")));

        // Submit the pipeline and execute the graph.
        pipeline.run();
    }


    /*
     * Custom Coder<User> that serializes User objects as comma-separated bytes ("userId,userName").
     */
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
     * Custom Coder<Game> that serializes Game objects as comma-separated bytes
     * ("userId,score,gameId,date").
     */
    // Custom Coder<Game> serializes Game objects.
    // Fixed upstream quirk: encode() writes 4 fields (indices 0..3), so decode() must read params[0..3] instead of params[0,2,3,4].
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
     * Reads gaming CSV lines, takes a fixed 100-line sample, and parses User records.
     * Output: PCollection<User> using UserCoder.
     */
    public static PCollection<User> getUserPCollection(Pipeline pipeline) {
        PCollection<String> rides = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"));
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);
        return rides.apply(sample).apply(Flatten.iterables()).apply(ParDo.of(new ExtractUserFn())).setCoder(UserCoder.of());
    }

    /*
     * Reads gaming CSV lines, takes a fixed 100-line sample, and parses Game records.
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
     * Utility DoFn that logs each element with an optional prefix without emitting downstream elements.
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
