# Provenance level control for Apache Flink

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25597073.svg)](https://doi.org/10.5281/zenodo.25597073)

Code, experiment scripts and raw data of a method that changes the detail of data provenance while
a stream-processing job runs. A controller watches a load signal and switches between three levels
without restarting the job. The results of the job stay the same; only the recorded provenance changes.

| Level | What is stored for a window with an anomaly |
|---|---|
| `DETAILED` | the time and value of every reading in the window |
| `SUMMARY` | the number of readings |
| `NONE` | nothing |

```mermaid
flowchart LR
  K[Kafka: sensor readings] --> P[attach the current level]
  S[load signal: CPU and heap, or backpressure] --> C[controller]
  C -- level, broadcast --> P
  P --> W[60 s window: aggregate, detect anomalies]
  W --> A[Kafka: alerts, same at every level]
  W --> R[OpenSearch: aggregated readings, same at every level]
  W --> L[OpenSearch: provenance, depends on the level]
```

There are two thresholds. After two polls in a row between them the controller goes from `DETAILED` to
`SUMMARY`. After two polls in a row above the higher one it goes straight to `NONE`. One poll of each kind
changes nothing. After three polls in a row below both thresholds it raises the level by one step.

This repository is complete: it builds, runs and checks the numbers without any other repository of the
author. The general part, the levels and the classes that carry provenance, is also published as a
library, [phd-urd](https://github.com/romanmoravskyi/phd-urd). The copy here, in
`org.romanmoravskyi.phd.provenance`, has the same code as version 1.0.0 of the library.

## Articles

1. R. Moravskyi, Y. Levus. Development of an Adaptive Data Provenance Control Method for
   Resource-Aware Real-Time Stream Processing. *Technology Audit and Production Reserves*, vol. 3,
   no. 2(89), pp. 60–65, 2026. https://doi.org/10.15587/2706-5448.2026.362294
   Code: tag `tapr-2026`. The controller uses CPU load and heap.
2. R. Moravskyi, Y. Levus. Control Signal Selection for Real-Time Provenance-Granularity in Apache
   Flink. IEEE CSIT 2026, accepted. The DOI will be added when the proceedings appear.
   Code and data: tag `csit-2026`. It compares backpressure, busy time, and CPU with heap as signals.

`main` holds the state of the second article. It runs the job types of both.

## Get the code

```
git clone https://github.com/romanmoravskyi/phd-tapr-csit-2026-provenance-level-control.git
cd phd-tapr-csit-2026-provenance-level-control
```

On Windows some paths are too long for Git with default settings. The longest path inside the repository
has 178 characters. Add `-c core.longpaths=true` after `git clone`, then run `git config core.longpaths true`
in the clone.

## Check the numbers without Docker

Python 3.9 or newer is enough:

```
python analysis/check_article_numbers.py
```

The script recomputes most numbers of the second article from `data/` and prints each one next to the
published value: calibration, Table I, the control run, Fig. 3 and Table II. It says `no data` for the
values whose raw data was lost. For the first article it can only check the arithmetic of Table 2,
because **the raw data of those 30 runs does not exist**. `data/tapr-published-runs.csv` repeats the
published values of Table 1.

To draw the two data figures of the second article as PDF files in `analysis/out/` (needs `matplotlib`
3.6 or newer):

```
python analysis/make_fig2.py
python analysis/make_fig3.py
```

## Build

Needed: JDK 17, Maven 3.6 or newer, .NET SDK 8. A newer SDK can build the load generator, but running it
needs the .NET 8 runtime. In the root of the repository:

```
mvn -f src/jobs/sensor-reading-anomaly-detection-job/pom.xml clean package
dotnet build -c Release src/experiments/shared/load-driver
```

The first command also runs 27 unit tests.

## Job types

All types read the same stream, use the same 60 s window and write the same alerts.

| `--job.type` | Provenance |
|---|---|
| `no-provenance` | none; the baseline for cost |
| `full-provenance` | always `DETAILED` |
| `adaptive-provenance` | level set by CPU and heap (first article) |
| `backpressure-provenance` | level set by backpressure (second article) |

Parameters behind the published numbers. The run scripts set them. The file `config.properties` has other
values and is read only when the job is started locally from an IDE. On a cluster the job takes its
parameters from the command line, and most of them have no default.

| Parameter | `adaptive-provenance` | `backpressure-provenance` |
|---|---|---|
| poll | 10 s | 5 s |
| hot polls to lower the level, cool polls to raise it | 2, 3 | 2, 3 |
| threshold for `SUMMARY` | CPU 0.30, heap 0.60 | 0.30 |
| threshold for `NONE` | CPU 0.40, heap 0.70 | 0.50 |

Workload: 5000 sensors, a target of 15 000 records per second, 30 % of the sensors anomalous, parallelism 8.

## Run the experiments

Also needed: Docker with Compose, and PowerShell. The scripts were run only on Windows, with PowerShell 5.1.
The stack is one Compose file: Kafka, Flink 1.19.1,
OpenSearch 2.15.0, Toxiproxy, Prometheus and Grafana. The TaskManager is limited to 4 CPUs and 4 GB. The
stack has no real passwords, so its ports are open only on the local machine (127.0.0.1): 3000, 5601, 8080,
8081, 8474, 9090, 9092, 9200, 9201, 9249, 9250 and 9600.

Run every command in PowerShell from the root of the repository. If Windows refuses to run scripts,
allow them for the open window: `Set-ExecutionPolicy -Scope Process Bypass`.

```powershell
# Delete the containers and volumes of this stack, start it again, create topics and indices
./deploy/Reset-Infra.ps1 -Force

# Short check: one job type, 3 minutes of load
./src/experiments/adapt-prov/Run-Experiment.ps1 -JobType adaptive-provenance -Minutes 3 -Reps 1

# Stall experiment, Table I: 4 min normal, 8 min with 6 s of added latency, 5 min recovery
$phases = @{ LatencyMs = 6000; BaselineMinutes = 4; StallMinutes = 8; RecoveryMinutes = 5 }
./src/experiments/ctrl-signal/Run-SinkThrottle.ps1 -JobType backpressure-provenance @phases
./src/experiments/ctrl-signal/Run-SinkThrottle.ps1 -JobType adaptive-provenance @phases
./src/experiments/ctrl-signal/Run-SinkThrottle.ps1 -JobType backpressure-provenance -ControlSignal busy -ProbeScope single @phases

# Control run: backpressure signal, one node
./src/experiments/ctrl-signal/Run-SinkThrottle.ps1 -JobType backpressure-provenance -ProbeScope single @phases

# Calibration of the throttle
./src/experiments/ctrl-signal/Calibrate-SinkThrottle.ps1 -LatencyLadder 0,2000,6000,12000

# Threshold sweep, Fig. 3
./src/experiments/ctrl-signal/Sweep-Thresholds.ps1

# Four job types, 3 x 30 minutes each, Table II
./src/experiments/ctrl-signal/Run-FourWay.ps1 -Minutes 30 -Reps 3

# When finished: delete the containers and volumes of this stack
docker compose down -v
```

| Run | Load time |
|---|---|
| short check, one job type | 3 min |
| stall experiment, one variant | 17 min |
| calibration, 4 steps | 12 min |
| threshold sweep, 8 cells | 80 min; about 1.5 h in total |
| four-way comparison | 6 h; a little more in total |

Before every run the scripts move the saved Kafka position of the job to the end of the input topic, so
that a run does not read the last records of the run before it.

A run normally gives 1500 alerts, one for each anomalous sensor. The detector compares a reading with the
mean of its window. If the anomalies happen to begin exactly at the start of a window, all readings of
these sensors in it are equal, and the run gives fewer alerts or none. This holds for every job type. It
depends on the second at which the load starts. If the job is a few seconds behind at the end of a
window, a few sensors can lose their alert in the same way.

Results go to `results/`. Use `-OutDir` to choose another folder. Grafana (http://localhost:3000, user and
password `admin`) has the dashboard "Flink Metrics" ready.

### Runs of the first article

The article has three job types and three lengths: five runs of 3 minutes, three of 15 and two of 30 for
each type. Anomalies begin after a third of the run, and the input topic has 16 partitions. With the
scripts of `main`:

```powershell
./deploy/Reset-Infra.ps1 -Force -Partitions 16
foreach ($type in 'no-provenance', 'adaptive-provenance', 'full-provenance') {
    ./src/experiments/adapt-prov/Run-Experiment.ps1 -JobType $type -Minutes 3  -AnomalyOffsetMin 1  -Reps 5
    ./src/experiments/adapt-prov/Run-Experiment.ps1 -JobType $type -Minutes 15 -AnomalyOffsetMin 5  -Reps 3
    ./src/experiments/adapt-prov/Run-Experiment.ps1 -JobType $type -Minutes 30 -AnomalyOffsetMin 10 -Reps 2
}
```

This is 6 hours of load. To use the original job, build the tag `tapr-2026` in a second clone and add
`-Jar <path of its jar>`. That job does not export its level, so the level columns and `prov_switches`
are then `NaN`. `backpressure_ms` is measured only for `backpressure-provenance`, the one job whose nodes
have fixed names, and is `NaN` for the others. The columns `cpu_tm_pct` and `heap_tm_pct` are means over
the run, `cpu_tm_last_pct` and `heap_tm_last_pct` are the last samples; the notes below say why both are
there.

What will differ on another machine: the absolute CPU values. The first article used an Intel Core
i7-11700, the second an Intel Core Ultra 7 155H, and their values must not be compared with each other.
Even on one machine the mean CPU of a job type moved by 0.4 to 4.1 points between two series, which also
had different builds. Compare job types only inside one series. The images of Prometheus, Grafana and
Kafka UI were not pinned during the original runs. They are pinned now, but the versions of the runs are
not known.

## Data

`data/` holds five folders with the raw measurements of the second article and one CSV with the
published values of the first. [data/README.md](data/README.md) describes the folders, the columns and
the job version of each series. One trap: **the time in file names is local time (UTC+3), although it
ends in `Z`**. The time columns inside the files are real UTC.

## Notes on the articles

These notes help to read the articles next to the code and data. They do not change the published numbers.

**Second article (CSIT 2026)**

- *Workload.* The article calls the workload byte-identical to the first study. The way the readings are
  generated, the rate and the number of sensors are the same; the generator was rewritten from a test
  into a console program. The generator logs in `data/` show `anomalyMode=edge`: the generator then had a
  second mode for another study, which is removed here, and `edge` is the behaviour of the published
  generator. Two settings differ. In the 30-minute runs of the first study the anomalies began at minute
  10, in the second study at minute 1. The input topic had 16 partitions in the first study and 8 in the
  second.
- *Builds.* The article names two changes between the builds: a fix in the detector of the no-provenance
  job and a new metric for the provenance level. There were two more that touch the measured jobs, both
  on 2026-07-15, after the three variants of the stall experiment and before the threshold sweep. First,
  the CPU and heap job now handles an anomaly at level `NONE` without an error. The code of the first
  article does not have this error. Second, when a poll of the Flink REST API brings no new reading, the
  backpressure controller no longer counts the old reading again. The second change matters only if a
  poll fails. The controller logs of the variants are lost, so it is not known whether that happened.
- *Policy.* The article says that two hot polls in a row lower the level by one step. The code goes from
  `DETAILED` straight to `NONE` when all counted polls are above the higher threshold. The data shows
  this in cells C2 and C3 of the threshold sweep and in the CPU and heap runs.
- *Lost data.* The CSV of variant 1 and the controller logs of the three variants were not kept. So the
  busy times of variant 1 in Table I, the exact seconds and saturation values of its switches, the pair
  0.773 and 0.096, and the CPU values of single polls of variant 2 (0.528, 0.53 to 0.61, 0.023) cannot be
  recomputed here. The time series of variant 1 does show its four switches. The run with busy ratios
  0.32 to 0.45 has no data either.
- *Rounding.* Three values in Table II were rounded twice. From the raw data they are 41.00 (printed
  41.01), 0.16 (printed 0.17) and 0.31 (printed 0.32).

**First article (Technology Audit and Production Reserves, 2026)**

- *Data.* The raw data of the 30 runs does not exist, so its numbers cannot be recomputed. A new run
  will give other absolute values.
- *Mean or last sample.* The article describes the CPU, heap and throughput columns of Table 1 as means
  over the run. The values were read from the three "AVG" panels of the Grafana dashboard, and these
  panels show the last sample of the chosen time range, not the mean. For run 10, the one run that can be
  checked, the panels in Fig. 3 show the values of Table 1. A new run should use the mean over the run,
  as the scripts here do. The numbers of the second article are means, computed by the scripts.
- *Code.* The tag was chosen by date: Fig. 3 shows run 10 with the job name and the date 2025-11-04, and
  the job code did not change between the last commit before that date and the tag. For the other 29
  runs the build was not recorded. The load test in the tag is newer than the runs: it was tidied in January
  2026, and the 30-minute case was added then.
- *Baseline detector.* In the code of the first article the no-provenance job used a threshold that
  grew with the variance of the readings, while the other job types used a fixed one. Whether it found
  the anomalies depended on when they began inside a window. In the first four-way series of the second
  study, which still had this detector, two of the three 30-minute baseline runs gave no alerts
  (`data/2026-07-16-fourway-30m`). `main` has the fixed threshold in all job types, and all twelve runs
  of the second series gave 1500 alerts. In the first series the run with alerts used about 0.1 points
  more CPU than the two without, which is within the spread of the runs. For the first article this
  difference was not measured.
- *Swapped times.* In both tags the no-provenance job writes `minTimestamp` and `maxTimestamp` of a
  window in each other's place in the stored aggregated readings. The alerts and the published numbers do
  not use them.
- *Repetitions.* Table 1 has five runs of 3 minutes, three of 15 minutes and two of 30 minutes per job type.

## Layout

| Path | Content |
|---|---|
| `src/jobs/sensor-reading-anomaly-detection-job` | the Flink job, Java 17 |
| `src/experiments` | run scripts and the load generator |
| `src/tests/PhD.Flink.Test.Common` | message model and serializers used by the generator |
| `deploy`, `docker-compose.yml` | the stack, index templates, Grafana dashboard |
| `analysis` | recomputation of the tables and figures |
| `data` | raw measurements |

## Licence, origin, citation

The code is under the Apache License 2.0 (`LICENSE`), the files in `data/` under
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Parts of the provenance code are derived from
[Ananke/GeneaLog](https://github.com/dmpalyvos/ananke) by Dimitris Palyvos-Giannas; see `NOTICE` and
the notes in the source files.

If you use this work, please cite the articles above. `CITATION.cff` has the same data for tools.
Releases of this repository are archived on Zenodo: https://doi.org/10.5281/zenodo.25597073
