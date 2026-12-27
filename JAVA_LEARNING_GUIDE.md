# Apache Beam with Java — Learning Guide & Path

> **Disclaimer & Attribution (Mandatory Notice):**
> The source code, examples, and learning content in this repository are taken from the official [Apache Beam repository](https://github.com/apache/beam/tree/master) and remain subject to their original Apache License, Version 2.0 headers and copyright notices. **AI assistance was used to generate the inline explanatory comments, Mermaid diagrams, and this learning guide** strictly for educational purposes. This guide is not officially affiliated with or endorsed by the Apache Software Foundation. Please refer to the upstream repository and official [Apache Beam documentation](https://beam.apache.org/documentation/) for authoritative, up-to-date details.

Welcome! This repository contains **348 annotated Java files** (plus associated Gradle build scripts, SQL, and C++ helper files) across `learning-content/`, `examples/java/`, and `examples/multi-language/`. Every Java file has concise, beginner-friendly inline comments explaining **what** each Beam concept does and **why** specific Java idioms are used.

> **Scope note:** This guide focuses strictly on **Java**. You can safely ignore `python-*` and `go-*` folders while following this path.

---

## Quick Start: Run Locally (Step-by-Step for Any Machine — Gradle 9)

The upstream `examples/java/build.gradle` files reference internal subprojects from the full Apache Beam monorepo (`org.apache.beam.module`, `:sdks:java:core`). To let **anyone** build and run locally without cloning the whole Beam repo, this folder provides a standalone root [`settings.gradle`](settings.gradle), [`build.gradle`](build.gradle), and [`run-learning.ps1`](run-learning.ps1) helper.

### Step 1: Verify Prerequisites
You need **JDK 17, 21, or 25** and **Gradle 9+**. Open a terminal and confirm both are installed:
```powershell
java -version
javac -version
gradle -version
```
> **Why JDK 25 works:** `build.gradle` sets `options.release = 17`, `options.fork = true`, and `-proc:none` (fixing the JDK 25 in-process `javac` NPE), and automatically passes `--add-opens` and `--enable-native-access=ALL-UNNAMED` to `runExample` and `test`. It also includes `slf4j-simple` so `LOG.info(...)` prints directly to your console.

### Step 2: Open the Repository Root
Make sure your terminal is inside the `learn-beam` folder (the directory containing `settings.gradle` and `build.gradle`):
```powershell
cd path\to\learn-beam
```

### Step 3: Build the Project (One-Time Dependency Download)
```powershell
gradle clean build -x test
```
- On the first run, Gradle downloads Apache Beam `2.65.0` and its dependencies from Maven Central into your local Gradle cache. Subsequent builds are fast and work offline (`gradle --offline build -x test`).
- **Note:** Niche subpackages that require external Confluent/GCP-ML/expansion-service JARs or newer Beam SDK APIs than `2.65.0` (`kafkatopubsub`, `datatokenization`, `multilanguage`, `subprocess`, `KafkaWordCountAvro`, `KafkaPassengerCountJson`, `BatchElementsExample`, `RateLimitedPubSubReader`, `RateLimiterSimple`, `BigQueryStreamingTornadoes`, `Snippets`) are excluded in `build.gradle` so the build stays clean.

### Step 4: Run Any `learning-content/` Lesson
Each lesson under `learning-content/` is a standalone file in the default Java package (80 separate `Task.java` files). Compiling them all together would collide on the class name `Task`, so run them **one file at a time**:

**Windows (PowerShell) — Recommended:**
```powershell
# First run caches the Beam classpath in .beam-classpath.txt via Gradle
.\run-learning.ps1 learning-content\introduction\introduction-concepts\pipeline-concepts\creating-pipeline\java-example\Task.java

# Run another lesson using the cached classpath
.\run-learning.ps1 learning-content\core-transforms\map\pardo-one-to-one\java-example\Task.java

# Pass optional pipeline arguments after the file path
.\run-learning.ps1 learning-content\io\text-io\text-io-local-read\java-example\Task.java
```

**macOS / Linux (bash / zsh):**
```bash
# 1. Build and cache the runtime classpath once via Gradle
gradle -q writeBeamClasspath

# 2. Compile and run any single learning-content file (replace <path> and <ClassName>)
CP="$(cat .beam-classpath.txt)"
mkdir -p .beam-run-classes
javac --release 17 -proc:none -cp "$CP" -d .beam-run-classes learning-content/core-transforms/map/pardo-one-to-one/java-example/Task.java
java \
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
  --enable-native-access=ALL-UNNAMED \
  -cp ".beam-run-classes:$CP" Task
```

### Step 5: Run Any `examples/java/` Pipeline with Gradle
Use the `runExample` task and pass the fully qualified class name via `-PmainClass`:
```powershell
# In-memory example (default mainClass in build.gradle is KeysExample)
gradle runExample "-PmainClass=org.apache.beam.examples.KeysExample"

# Another in-memory core transform example
gradle runExample "-PmainClass=org.apache.beam.examples.MapElementsExample"

# End-to-end WordCount using local input and writing local output
gradle runExample "-PmainClass=org.apache.beam.examples.WordCount" "-Pexec.args=--inputFile=examples/java/src/test/resources/testInput.txt --output=build/wordcount-out"

# Windowing example
gradle runExample "-PmainClass=org.apache.beam.examples.WindowExample"
```
> **Expected JDK 25 warnings (harmless):** You may see `sun.misc.Unsafe::arrayBaseOffset` and `Unsupported Java version: 25, falling back to: 21`. These do not affect local `DirectRunner` execution.

### Step 6: Run Beam Unit Tests (`TestPipeline` + `PAssert`)
```powershell
# Run a single test class
gradle test --tests org.apache.beam.examples.WordCountTest

# Run the streaming TestStream example test
gradle test --tests org.apache.beam.examples.complete.game.LeaderBoardTest

# Run all compiled unit tests
gradle test
```

### Step 7: Troubleshooting Common Issues
| Issue | Fix |
|---|---|
| `Execution of scripts is disabled on this system` (PowerShell) | Run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` or invoke `powershell -ExecutionPolicy Bypass -File .\run-learning.ps1 <file>` |
| `ClassNotFoundException` or stale JARs after editing `beamVersion` | Delete `.beam-classpath.txt` and `.beam-run-classes/` and re-run |
| `InaccessibleObjectException` on JDK 21/25 | Run via `gradle runExample`, `gradle test`, or `run-learning.ps1`, which include the required `--add-opens` flags |
| Example fails with `gs://...` or BigQuery/Kafka auth error | Some examples read public GCS buckets, BigQuery tables, or Kafka brokers; swap `--inputFile` to a local file like `examples/java/src/test/resources/testInput.txt` or start with in-memory examples (`CreateExample`, `KeysExample`, `MapElementsExample`) |
| `Could not find or load main class` with `run-learning.ps1` | Some `learning-content/` files are templates (`java-challenge`) or snippets marked `never_run: true` (e.g., `multi-pipeline`) that need an external expansion service |
| `Unknown property` / dot-splitting error in PowerShell | Wrap Gradle `-P` flags in double quotes: `"-PmainClass=..."` |
| `NullPointerException: this.hashes is null` during compile on JDK 25 | Already fixed in `build.gradle` with `options.fork = true` and `-proc:none` |
| `NoClassDefFoundError: SerializableMatcher` at runtime | Already fixed in `build.gradle` by declaring `junit` and `hamcrest` as `implementation` dependencies |

### Note on Subproject Gradle Files
The nested `examples/java/**/build.gradle` files use Beam's internal monorepo plugin (`id 'org.apache.beam.module'`). Keep them as annotated architectural references — the root [`settings.gradle`](settings.gradle) and [`build.gradle`](build.gradle) handle the standalone local build.

---

## Mental Model: Read Every Beam Program in 4 Steps

```mermaid
flowchart LR
    A["1. PipelineOptions\n(Parse CLI flags)"] --> B["2. Pipeline.create()\n(Build DAG graph)"]
    B --> C["Read / Create.of()\n(Input PCollection)"]
    C --> D["3. .apply(PTransform)\n(Immutable transforms)"]
    D --> E["Output PCollection"]
    E --> F["4. pipeline.run()\n(Submit to Runner)"]
    F --> G["DirectRunner (local)\nFlink / Spark / Dataflow"]
```

Almost every Apache Beam Java pipeline follows this exact shape:

1. **Configure (`PipelineOptions`)** — Parse CLI flags into a typed options interface (`PipelineOptionsFactory.fromArgs(args).withValidation().as(...)`).
2. **Create (`Pipeline` & Input `PCollection`)** — Build the DAG graph (`Pipeline.create(options)`) and ingest data via `Create.of(...)`, `TextIO.read()`, `KafkaIO.read()`, `BigQueryIO.read()`, etc.
3. **Transform (`apply(...)`)** — Chain immutable `PTransform` operations (`ParDo`, `MapElements`, `Combine`, `GroupByKey`, `Window`, `SqlTransform`). Nothing executes yet!
4. **Run (`pipeline.run()`)** — Submit the graph to a runner (`DirectRunner` locally, or Flink / Spark / Dataflow in production).

### Key Java + Beam Idioms You Will See Everywhere
- **Immutability:** Transforms never mutate an input `PCollection`; they always return a new `PCollection`.
- **Serializability:** `DoFn`, `CombineFn`, and lambdas passed to transforms are serialized and shipped to workers, so fields must be `Serializable` (or initialized in `@Setup`).
- **Type Erasure:** Java erases generic types at runtime, so Beam often uses `TypeDescriptors.strings()`, `new TupleTag<T>() {}` (anonymous subclass `{}`), or explicit `setCoder(...)`.
- **`KV<K, V>`:** Keyed operations (`GroupByKey`, `Combine.perKey`, `CoGroupByKey`, stateful `DoFn`) require a `PCollection<KV<K, V>>`.
- **Composite `PTransform`:** Real-world pipelines group related transforms into a subclass of `PTransform<InputT, OutputT>` overriding `expand(...)`.
- **Lazy Execution:** Calling `.apply(...)` only builds the execution graph. Work starts when `pipeline.run()` (and optionally `.waitUntilFinish()`) is called.

---

## Recommended Learning Path

```mermaid
flowchart TD
    S1["Stage 1: Foundations\n(Pipeline, Options, WordCount)"] --> S2["Stage 2: Common Transforms\n(Count, Sum, Filter, WithKeys)"]
    S2 --> S3["Stage 3: Core Transforms\n(ParDo, GBK, Combine, Side Inputs)"]
    S3 --> S4["Stage 4: Schemas & SQL\n(Row, Select, Join, SqlTransform)"]
    S3 --> S5["Stage 5: Windowing & Triggers\n(Event Time, Watermarks, Late Data)"]
    S4 --> S6["Stage 6: I/O & Capstones\n(Text, BigQuery, Kafka, REST)"]
    S5 --> S6
    S6 --> S7["Stage 7: Testing Pipelines\n(TestPipeline, PAssert, TestStream)"]
    S7 --> S8["Stage 8: Production Patterns\n(SDF, WebAPIs, Iceberg, Multi-lang)"]
```

Follow the stages in order. Within each stage, read the `java-example/` first, attempt the `java-challenge/` yourself (guiding `// TODO:` comments are provided without spoiling the answer), and then compare with `java-solution/`.

### Stage 1 — Foundations (`learning-content/introduction/`)
Goal: Create a `Pipeline`, configure `PipelineOptions`, and load your first `PCollection`.

1. [`creating-pipeline/java-example/Task.java`](learning-content/introduction/introduction-concepts/pipeline-concepts/creating-pipeline/java-example/Task.java) — Minimal `Pipeline` + `Create.of(...)` + `LogOutput` helper `DoFn`.
2. [`setting-pipeline/java-example/Task.java`](learning-content/introduction/introduction-concepts/pipeline-concepts/setting-pipeline/java-example/Task.java) — Defining custom `PipelineOptions`.
3. [`from-memory/java-example/from_memory.java`](learning-content/introduction/introduction-concepts/creating-collections/from-memory/java-example/from_memory.java) — In-memory `PCollection` with `Create`.
4. [`reading-from-text/java-example/TextIOExample.java`](learning-content/introduction/introduction-concepts/creating-collections/reading-from-text/java-example/TextIOExample.java) — Reading lines with `TextIO.read()`.
5. [`reading-from-csv/java-example/CSVExample.java`](learning-content/introduction/introduction-concepts/creating-collections/reading-from-csv/java-example/CSVExample.java) — Reading and parsing CSV input.

**Then reinforce with:**
- [`MinimalWordCount.java`](examples/java/src/main/java/org/apache/beam/examples/MinimalWordCount.java) — Simplest end-to-end WordCount.
- [`WordCount.java`](examples/java/src/main/java/org/apache/beam/examples/WordCount.java) — Best-practice WordCount with static `DoFn`, composite `PTransform`, metrics, and custom `PipelineOptions`.
- [`DebuggingWordCount.java`](examples/java/src/main/java/org/apache/beam/examples/DebuggingWordCount.java) — Filtering, logging, metrics, and `PAssert`.
- [`PicoWordCount.java`](examples/java/src/main/java/org/apache/beam/examples/PicoWordCount.java) — Ultra-concise lambda-based WordCount.

```mermaid
flowchart LR
    I["TextIO.read()\n(lines of King Lear)"] --> E["ParDo: ExtractWordsFn\n(1 line -> N words)"]
    E --> C["Count.perElement()\n(word -> KV of word, count)"]
    C --> F["MapElements: FormatAsTextFn\n('word: count')"]
    F --> O["TextIO.write()\n(sharded output files)"]
```

---

### Stage 2 — Common Transforms (`learning-content/common-transforms/`)
Goal: Learn built-in aggregations and utility transforms before writing custom ones.

1. [`aggregation/count`](learning-content/common-transforms/aggregation/count/java-example/Task.java), [`min`](learning-content/common-transforms/aggregation/min/java-example/Task.java), [`max`](learning-content/common-transforms/aggregation/max/java-example/Task.java), [`mean`](learning-content/common-transforms/aggregation/mean/java-example/Task.java), [`sum`](learning-content/common-transforms/aggregation/sum/java-example/Task.java)
2. [`filter/java-example/Task.java`](learning-content/common-transforms/filter/java-example/Task.java) — `Filter.by(...)`
3. [`with-keys/java-example/Task.java`](learning-content/common-transforms/with-keys/java-example/Task.java) — Converting `T` into `KV<K, T>`
4. Practice: [`motivating-challenge/java-challenge`](learning-content/common-transforms/motivating-challenge/java-challenge/Task.java) → [`java-solution`](learning-content/common-transforms/motivating-challenge/java-solution/Task.java)

**Standalone quick-reference examples (`examples/java/src/main/java/org/apache/beam/examples/`):**
- Creation & element extraction: `CreateExample.java`, `KeysExample.java`, `ValuesExample.java`, `KvSwapExample.java`, `ToStringExample.java`, `RegexExample.java`
- Aggregations: `CountExample.java`, `CountPerKeyExample.java`, `SumExample.java`, `SumPerKeyExample.java`, `MinExample.java`, `MinPerKeyExample.java`, `MaxExample.java`, `MaxPerKeyExample.java`, `MeanExample.java`, `MeanPerKeyExample.java`, `TopExample.java`, `LatestExample.java`, `SampleExample.java`, `DistinctExample.java`, `ApproximateQuantilesExample.java`

---

### Stage 3 — Core Transforms (`learning-content/core-transforms/`)
Goal: Master the fundamental Beam programming model (`ParDo`, `DoFn`, grouping, combining, branching, side inputs, and composite transforms).

1. **Element-wise transforms:**
   - [`map/map-elements`](learning-content/core-transforms/map/map-elements/java-example/Task.java) (1:1)
   - [`map/flat-map-elements`](learning-content/core-transforms/map/flat-map-elements/java-example/Task.java) (1:N)
   - [`map/pardo-one-to-one`](learning-content/core-transforms/map/pardo-one-to-one/java-example/Task.java) and [`map/pardo-one-to-many`](learning-content/core-transforms/map/pardo-one-to-many/java-example/Task.java) (`DoFn`, `@Element`, `OutputReceiver`)
2. **Grouping & Joins:**
   - [`map/group-by-key`](learning-content/core-transforms/map/group-by-key/java-example/Task.java) (`GroupByKey`)
   - [`map/co-group-by-key`](learning-content/core-transforms/map/co-group-by-key/java-example/Task.java) (`CoGroupByKey` + `KeyedPCollectionTuple`)
3. **Combining (distributed reduce):**
   - [`combine/simple-function`](learning-content/core-transforms/combine/simple-function/java-example/Task.java)
   - [`combine/binary-combine-fn`](learning-content/core-transforms/combine/binary-combine-fn/java-example/Task.java)
   - [`combine/combine-fn`](learning-content/core-transforms/combine/combine-fn/java-example/Task.java) (accumulator pattern: `createAccumulator` → `addInput` → `mergeAccumulators` → `extractOutput`)
   - [`combine/combine-per-key`](learning-content/core-transforms/combine/combine-per-key/java-example/Task.java)
4. **Routing & Reuse:**
   - [`branching`](learning-content/core-transforms/branching/java-example/Task.java), [`flatten`](learning-content/core-transforms/flatten/java-example/Task.java), [`partition`](learning-content/core-transforms/partition/java-example/Task.java)
   - [`additional-outputs`](learning-content/core-transforms/additional-outputs/java-example/Task.java) (`TupleTag`, `PCollectionTuple`, `MultiOutputReceiver`)
   - [`side-inputs`](learning-content/core-transforms/side-inputs/java-example/Task.java) (`PCollectionView`, `.withSideInputs(...)`)
   - [`composite`](learning-content/core-transforms/composite/java-example/Task.java) (custom `PTransform`)
5. **Challenges:** `motivating-challenge-1` through `motivating-challenge-4`

**Reinforce with (`examples/java/src/main/java/org/apache/beam/examples/`):**
- `MapElementsExample.java`, `FlatMapElementsExample.java`, `PartitionExample.java`, `CoGroupByKeyExample.java`, `CombineExample.java`, `CoCombineTransformExample.java`, `ViewExample.java`, `ReifyExample.java`, `BatchElementsExample.java`, `GroupIntoBatchesExample.java`

#### Coach Cheat Sheet: Which Transform Should I Pick?

```mermaid
flowchart TD
    Start["What do you need to do?"] --> Q1["Transform each element"]
    Start --> Q2["Aggregate or join"]
    Start --> Q3["Split or combine streams"]

    Q1 --> M1["1-to-1 simple -> MapElements"]
    Q1 --> M2["1-to-N simple -> FlatMapElements"]
    Q1 --> M3["Complex / multi-output / state -> ParDo (DoFn)"]

    Q2 --> A1["Reduce (sum, count, avg) -> Combine"]
    Q2 --> A2["Collect all values per key -> GroupByKey"]
    Q2 --> A3["Join 2+ keyed PCollections -> CoGroupByKey"]

    Q3 --> R1["Merge same type -> Flatten"]
    Q3 --> R2["Split into N PCollections -> Partition"]
    Q3 --> R3["Dynamic tags / dead-letter -> TupleTag + PCollectionTuple"]
```

#### `DoFn` Worker Lifecycle (Where to Put Setup Code)

```mermaid
stateDiagram-v2
    [*] --> Setup : "@Setup (once per worker)"
    Setup --> StartBundle : "@StartBundle (batch start)"
    StartBundle --> ProcessElement : "@ProcessElement (each record)"
    ProcessElement --> ProcessElement : "next record in bundle"
    ProcessElement --> FinishBundle : "@FinishBundle (flush batch)"
    FinishBundle --> StartBundle : "next bundle"
    FinishBundle --> Teardown : "@Teardown (close clients)"
    Teardown --> [*]
```

> **Coach tip:** Open expensive resources (HTTP clients, DB pools) in `@Setup`, flush buffered writes in `@FinishBundle`, and close them in `@Teardown` — never inside `@ProcessElement`.

#### Why `CombineFn` Beats `GroupByKey` for Aggregations

```mermaid
flowchart LR
    subgraph W1["Worker 1"]
      D1["1, 2, 3"] --> A1["addInput -> acc: 6"]
    end
    subgraph W2["Worker 2"]
      D2["4, 5"] --> A2["addInput -> acc: 9"]
    end
    A1 --> M["mergeAccumulators(6, 9) -> 15"]
    A2 --> M
    M --> Out["extractOutput -> 15"]
```

---

### Stage 4 — Schemas & Beam SQL (`learning-content/schema-based-transforms/` & `examples/java/sql/`)
Goal: Work with structured rows instead of raw strings or manual `KV` pairs.

1. [`schema-concept/creating-schema`](learning-content/schema-based-transforms/schema-concept/creating-schema/java-example/Task.java) and [`coder`](learning-content/schema-based-transforms/coder/java-example/Task.java)
2. [`convert`](learning-content/schema-based-transforms/convert/java-example/Task.java), [`select`](learning-content/schema-based-transforms/select/java-example/Task.java), [`filter`](learning-content/schema-based-transforms/filter/java-example/Task.java), [`rename`](learning-content/schema-based-transforms/rename/java-example/Task.java)
3. [`group`](learning-content/schema-based-transforms/group/java-example/Task.java), [`join`](learning-content/schema-based-transforms/join/java-example/Task.java), [`co-group`](learning-content/schema-based-transforms/co-group/java-example/Task.java)
4. Challenge: `motivating-challenge/java-challenge` → `java-solution`
5. SQL examples:
   - [`learning-content/cross-language/sql-transform/java-example/Task.java`](learning-content/cross-language/sql-transform/java-example/Task.java)
   - [`examples/java/sql/.../SqlTransformExample.java`](examples/java/sql/src/main/java/org/apache/beam/examples/SqlTransformExample.java)
   - [`examples/java/sql/.../SchemaTransformExample.java`](examples/java/sql/src/main/java/org/apache/beam/examples/SchemaTransformExample.java)

---

### Stage 5 — Time, Windowing & Triggers (Streaming Core)
Goal: Understand event time vs. processing time, windows, watermarks, triggers, and late data.

1. **Windowing (`learning-content/windowing/`):**
   - [`adding-timestamp`](learning-content/windowing/adding-timestamp/java-example/Task.java)
   - [`fixed-time-window`](learning-content/windowing/fixed-time-window/java-example/Task.java)
   - [`sliding-time-window`](learning-content/windowing/sliding-time-window/java-example/Task.java)
   - [`session-window`](learning-content/windowing/session-window/java-example/Task.java)
   - [`global-window`](learning-content/windowing/global-window/java-example/Task.java)
   - Challenge: `motivating-challenge/java-challenge` → `java-solution`
2. **Triggers (`learning-content/triggers/`):**
   - [`event-time-trigger`](learning-content/triggers/event-time-trigger/java-example/Task.java) (`AfterWatermark`)
   - [`processing-trigger`](learning-content/triggers/processing-trigger/java-example/Task.java) (`AfterProcessingTime`)
   - [`data-driven-trigger`](learning-content/triggers/data-driven-trigger/java-example/Task.java) (`AfterPane.elementCountAtLeast`)
   - [`composite-trigger`](learning-content/triggers/composite-trigger/java-example/Task.java) (`Repeatedly`, early/late firings)
   - Challenge: `motivating-challenge/java-challenge` → `java-solution`

**Reinforce with real streaming examples:**
- `WindowExample.java`, `WindowedWordCount.java`, `common/WriteOneFilePerWindow.java`
- Progressive gaming series (`examples/java/src/main/java/org/apache/beam/examples/complete/game/`):
  1. `UserScore.java` (batch total per user)
  2. `HourlyTeamScore.java` (fixed windows + event time)
  3. `LeaderBoard.java` (streaming, watermarks, early/late triggers, allowed lateness)
  4. `GameStats.java` (side inputs + abuse filtering + session windows)
  5. `StatefulTeamScore.java` (per-key `ValueState` / `@StateId`)

#### Streaming Model: Windows, Watermarks & Triggers (`LeaderBoard.java`)

```mermaid
sequenceDiagram
    participant Events as Event Stream (with Event Timestamps)
    participant Win as FixedWindows (e.g. 1 hour)
    participant WM as Watermark & Trigger

    Events->>Win: On-time event arrives
    Win->>WM: AfterProcessingTime fires EARLY (speculative pane)
    Note over WM: Watermark passes end of window
    Win->>WM: AfterWatermark fires ON-TIME pane
    Events->>Win: Late event arrives (within Allowed Lateness)
    Win->>WM: Trigger fires LATE pane (accumulating or discarding)
    Note over Win: Past Allowed Lateness -> window closes, late data dropped
```

---

### Stage 6 — I/O Connectors & Capstone Challenges
Goal: Connect Beam to files, Kafka, BigQuery, REST APIs, Iceberg/Delta Lake, and CDAP.

1. **`learning-content/io/`:**
   - Local & GCS text files: `text-io-local-read`, `text-io-local-write`, `text-io-gcs-read`, `text-io-gcs-write`
   - BigQuery: `read-table`, `read-query`, `table-schema`, `beam-schema`
   - Kafka: `kafka-read`, `kafka-write`
   - REST APIs: `rest-api`
2. **Kafka & Streaming (`examples/java/`):**
   - `KafkaStreaming.java`, `KafkaWordCountJson.java`, `KafkaWordCountAvro.java`, `KafkaPassengerCountJson.java`
   - `complete/kafkatopubsub/` (production-style Kafka → Pub/Sub pipeline with Avro & SSL)
3. **Final Challenges (`learning-content/final-challenge/`):**
   - `final-challenge-1` (challenge → solution)
   - `final-challenge-2` (challenge → solution)

---

### Stage 7 — Testing Beam Pipelines (`examples/java/src/test/java/`)
Goal: Verify transforms deterministically without spinning up a cluster.

Study these tests in order:
1. `WordCountTest.java` & `DebuggingWordCountTest.java` — `@Rule TestPipeline`, `Create.of(...)`, `PAssert.that(...).containsInAnyOrder(...)`.
2. `MinimalWordCountTest.java` — Mocking GCS with Mockito.
3. `complete/game/LeaderBoardTest.java` & `StatefulTeamScoreTest.java` — Deterministic streaming event-time & watermark testing using **`TestStream`**.
4. `cookbook/*Test.java` — Unit testing joins, filters, combines, triggers, and BigQuery transforms.
5. `complete/kafkatopubsub/KafkaToPubsubE2ETest.java` — Integration testing with Testcontainers (see `src/test/resources/testcontainers.properties`).

---

### Stage 8 — Advanced & Production Patterns
Explore these once you're comfortable with Stages 1–7:

- **Splittable DoFn (SDF):** [`learning-content/splittable-dofn/splittable/java-example/Task.java`](learning-content/splittable-dofn/splittable/java-example/Task.java) — Custom parallelizable sources with `RestrictionTracker`.
- **Cookbook recipes:** `examples/java/src/main/java/org/apache/beam/examples/cookbook/` (BigQuery, joins, filters, combines, triggers).
- **Complete pipelines:** `examples/java/src/main/java/org/apache/beam/examples/complete/` (`AutoComplete`, `TfIdf`, `TopWikipediaSessions`, `TrafficMaxLaneFlow`, `TrafficRoutes`, `StreamingWordExtract`, and `datatokenization/` dead-letter/failsafe pattern).
- **Rate limiting:** `RateLimiterSimple.java`, `RateLimitedPubSubReader.java`.
- **Web APIs (`RequestResponseIO`):** `examples/java/webapis/` (retries, caching, custom coders, HTTP & Gemini AI callers).
- **Iceberg & Delta Lake CDC:** `examples/java/iceberg/` (Managed I/O, Iceberg REST catalog, `sql/delta_to_iceberg.sql`, `sql/delta_to_iceberg_cdc.sql`).
- **CDAP Connectors:** `examples/java/cdap/` (`hubspot`, `salesforce`, `servicenow`, `zendesk`).
- **Subprocess execution from `DoFn`:** `examples/java/src/main/java/org/apache/beam/examples/subprocess/` (includes C++ helpers `Echo.cc` / `EchoAgain.cc`).
- **Twitter stream generator:** `examples/java/twitter/`.
- **Multi-language / Cross-language Java Transforms:** `examples/multi-language/` (`ExternalTransformBuilder`, `ExternalTransformRegistrar`, `SchemaTransformProvider`, `@AutoService`, `ExpansionService`) and `examples/java/src/main/java/org/apache/beam/examples/multilanguage/`.

---

## Associated Build Files (Gradle)
If you want to understand how dependencies, runners, and execution tasks are wired:
- `examples/java/build.gradle` — Main dependencies (`:sdks:java:core`, I/Os, `DirectRunner`, `wordCount` & `exec` tasks).
- `examples/java/common.gradle` — Runner configurations (`DirectRunner`, `FlinkRunner`, `SparkRunner`, `DataflowRunner`, `PrismRunner`) and shared `execute` task.
- Subproject Gradle files: `cdap/build.gradle`, `cdap/*/build.gradle`, `iceberg/build.gradle`, `sql/build.gradle`, `twitter/build.gradle`, `webapis/build.gradle`, and `examples/multi-language/build.gradle`.

*Note: These folders are copied from the Apache Beam repository, so Gradle commands like `./gradlew :examples:java:wordCount` require being inside the full Beam root repo (with `settings.gradle` and `:sdks:java:core`).*

---

## Fixed Upstream Quirks & Remaining Notes
The following pre-existing quirks from the upstream Apache Beam files have been **fixed for learners** (with inline `// Fixed upstream quirk:` comments explaining each change):
- `examples/java/src/main/java/org/apache/beam/examples/KeysExample.java` — Renamed `valuesOnly` → `keysOnly` and updated log strings from `Values.create` → `Keys.create` to match the actual transform.
- `learning-content/schema-based-transforms/join/java-example/Task.java` — Fixed `GameCoder.decode()` array indexing from `params[0, 2, 3, 4]` to `params[0..3]` to match the 4 fields written by `encode()`.
- `learning-content/schema-based-transforms/select/java-example/Task.java` — Updated `shortInfoSchema`'s second field from `"gameId"` to `"userName"` to match `Select.fieldNames("userId", "userName")`.
- `learning-content/schema-based-transforms/rename/java-example/Task.java` — Changed `RowCoder.of(type)` to `RowCoder.of(pCollection.getSchema())` so the coder matches the renamed schema (`id`, `name`).
- `learning-content/triggers/motivating-challenge/java-challenge/Task.java` — Corrected playground metadata description from `"solution"` to challenge template.
- `learning-content/cross-language/multi-pipeline/java-example/Task.java` — Added missing Java/Beam `import` statements so the snippet reads/compiles cleanly as a reference.
- `examples/java/twitter/src/main/java/org/apache/beam/examples/twitterstreamgenerator/TwitterStream.java` — Chained the previously unused `Window.configure().triggering(...)` directly onto `tweetStream` (with `.discardingFiredPanes()` and `.withAllowedLateness(Duration.ZERO)`).
- `examples/java/iceberg/.../IcebergRestCatalogCDCExample.java` — Changed `Duration.standardMinutes(10)` to `Duration.standardHours(1)` and added `.withMinuteOfHour(0)` truncation to match `"ApplyHourlyWindow"` and `HOURLY_PASSENGER_COUNT_SCHEMA`.

- `learning-content/windowing/global-window/java-example/` — Renamed folder from upstream typo `java-examle` to `java-example`.
