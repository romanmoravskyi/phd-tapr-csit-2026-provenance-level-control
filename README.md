# Provenance level control for Apache Flink: state of the first article

This tag, `tapr-2026`, holds the code behind

> R. Moravskyi, Y. Levus. Development of an Adaptive Data Provenance Control Method for Resource-Aware
> Real-Time Stream Processing. *Technology Audit and Production Reserves*, vol. 3, no. 2(89), pp. 60–65,
> 2026. https://doi.org/10.15587/2706-5448.2026.362294

A controller reads the CPU load and the heap of a Flink TaskManager and switches the detail of the
recorded provenance between `DETAILED`, `SUMMARY` and `NONE` without restarting the job.

A later state is on the branch `main` (tag `csit-2026`). It has scripts that make the runs of this
article too, a second controller that uses backpressure, raw data of the second article (IEEE CSIT 2026,
accepted) and notes on both articles. Both states are complete and need no other repository. The classes in
`org.romanmoravskyi.phd.provenance` are also published as a library,
[phd-urd](https://github.com/romanmoravskyi/phd-urd).

**The raw data of the 30 published runs does not exist**, so the numbers of Table 1 cannot be
recomputed. The published values were read from Grafana. A new run will give other absolute values.

## Build

Needed: JDK 17, Maven 3.6 or newer, .NET SDK 8, Git. A newer SDK can build the test project, but running
it needs the .NET 8 runtime. For the runs also Docker Compose.

On Windows some paths are too long for Git with default settings. Clone with
`git clone -c core.longpaths=true <address>`, then run `git config core.longpaths true` in the clone.

```
mvn -f src/jobs/sensor-reading-anomaly-detection-job/pom.xml clean package
dotnet build src/tests/PhD.Flink.Test.sln
```

## Run

Table 1 has, for each of the three job types, five runs of 3 minutes, three of 15 and two of 30. The
script `Run-Experiment.ps1` on `main` makes such runs and computes the means; it accepts the jar of
this tag. The steps by hand:

1. Start the stack and create the topics, the input with 16 partitions as in the article. The stack has no
   real passwords, so its ports are open only on the local machine (127.0.0.1).

   ```
   docker compose up -d
   docker exec level-control-kafka-broker kafka-topics --bootstrap-server localhost:9092 --create --topic input.raw-sensor-reading --partitions 16 --replication-factor 1
   docker exec level-control-kafka-broker kafka-topics --bootstrap-server localhost:9092 --create --topic output.sensor-anomaly-alert --partitions 16 --replication-factor 1
   ```

2. In Flink (http://localhost:8081) upload
   `src/jobs/sensor-reading-anomaly-detection-job/target/sensor-reading-anomaly-detection-job-tapr-2026.jar`
   and submit it with parallelism 8 and the arguments below.
3. Start the load. The test has three cases: 3, 15 and 30 minutes. This command runs them one after another
   into the same job:

   ```
   dotnet test src/tests/PhD.Flink.Test.Integration --filter "Name~Steady_Run_Constant_Rate_With_AnomalyBurst"
   ```

   To run one case at a time, start it from the test explorer of an IDE, or use the script on `main`.
4. Read the result in Prometheus (http://localhost:9090) at the end of the run. The mean CPU load over a
   3-minute run is `avg_over_time(flink_taskmanager_Status_JVM_CPU_Load[3m])`.
5. Before the next run, cancel the job in Flink and wait until its state is `CANCELED`. All jobs read
   with one consumer group, and the next job continues from the saved position of that group, so it would
   read the last records of this run again. Move the position to the end of the topic:

   ```
   docker exec level-control-kafka-broker kafka-consumer-groups --bootstrap-server kafka-broker:29092 --group sensor-reading-processor --topic input.raw-sensor-reading --reset-offsets --to-latest --execute
   ```

6. When finished, or before switching to `main`: `docker compose down -v`.

Grafana (http://localhost:3000, user and password `admin`) has the dashboard "Flink Metrics" ready. **Its
three "AVG" panels show the last sample of the chosen time range, not the mean.** The values of Table 1
were read from these panels, while the article describes its CPU, heap and throughput columns as means
over the run. For run 10, the one run that can be checked, the panels in Fig. 3 show the values of
Table 1. Use the mean over the run for new measurements.

Common arguments; set the last one to `no-provenance`, `full-provenance` or `adaptive-provenance`:

```
--source.bootstrap.servers kafka-broker:29092 --source.topic input.raw-sensor-reading --source.group sensor-reading-processor --processing.windows.size.seconds 60 --sink.bootstrap.servers kafka-broker:29092 --sink.topic output.sensor-anomaly-alert --sink.opensearch.hostname opensearch-node --sink.opensearch.port 9200 --sink.opensearch.batch.size 100 --sink.opensearch.batch.interval.milliseconds 1000 --sink.opensearch.aggregated-readings.index sensor-readings.aggregated --sink.opensearch.anomaly-provenance.index sensor-readings.anomaly.provenance --job.type adaptive-provenance
```

For `adaptive-provenance` add the parameters of the article. The file `config.properties` has other
values and is read only in a local run from an IDE.

```
--control.poll.ms 10000 --control.escalate.polls 2 --control.cooldown.polls 3 --control.cpu.toNone 0.4 --control.cpu.toSummary 0.3 --control.heap.toNone 0.7 --control.heap.toSummary 0.6
```

## What to know about this code

- The threshold of the anomaly detector in the `no-provenance` job grows with the variance of the
  readings. In the other two job types it is fixed. Whether the baseline finds the anomalies depends
  on when they begin inside a window, so it can give no alerts. `main` has the fixed threshold everywhere.
- At level `NONE` the job still writes a provenance document for an anomaly, with the alert id, the
  sensor, the time and the level but without provenance content. On `main` it writes no document.
- The `no-provenance` job writes `minTimestamp` and `maxTimestamp` of a window in each other's place in the
  stored aggregated readings. The alerts and the published numbers do not use them.
- The load test is newer than the published runs. It was tidied in January 2026, and the 30-minute case was
  added then. The job code did not change.
- The images of Prometheus, Grafana and Kafka UI were not pinned during the original runs. They are
  pinned here, but the versions of the runs are not known.

## Licence, origin, citation

Apache License 2.0 (`LICENSE`). Parts of the provenance code are derived from
[Ananke/GeneaLog](https://github.com/dmpalyvos/ananke) by Dimitris Palyvos-Giannas; see `NOTICE` and the
notes in the source files. To cite this work use the article above; `CITATION.cff` has the same data.
