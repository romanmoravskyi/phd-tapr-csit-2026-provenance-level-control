# Data

Raw measurements of the second article (CSIT 2026) and the published per-run values of the first
article (Technology Audit and Production Reserves, 2026).

The files are byte-identical copies of the originals. The one change of form: the largest log is
stored as `.gz`. Licence: CC BY 4.0.

To check the files (Linux, macOS or Git Bash):

```bash
cd data
sha256sum -c SHA256SUMS
```

SHA-256 of the large log after unpacking (`gunzip -k 2026-07-16-fourway-30m/*.gz`):
`8d8139b46b0dc975bd516aed7ae697053868511d3c1a5f073a56ca1e937a0c94`.

## Which folder gives which result

| Folder | Result in the CSIT article | Job version of the run | SHA-1 of the jar, from the log |
|---|---|---|---|
| `2026-07-15-sinkthrottle` | calibration, Table I, Fig. 2 | built before the version number was raised; see below | not recorded |
| `2026-07-16-threshold-sweep` | Fig. 3, threshold sweep | 1.3.2.0 | `67830847c7ec90c14bf76ea7269163378fcc76f2` |
| `2026-07-16-fourway-30m` | first four-way series, used only for the change between series | 1.3.2.0 | `67830847c7ec90c14bf76ea7269163378fcc76f2` |
| `2026-07-29-fourway-rerun` | Table II | 1.4.0.0 | `df1b96f262dd05d05b37b53b9882c170646396fe` (smoke run of 2026-07-29) |
| `2026-08-08-probe-scope` | control run | 1.4.0.0 | not recorded |

`tapr-published-runs.csv` holds the 30 rows of Table 1 of the first article. These are published
values. The raw files of those runs do not exist. Its columns: number of the run in the article, job type,
length in minutes, mean CPU load, mean heap and mean throughput as the article names them, and the source
of the row.

The version numbers come from the notes made at the time of the runs; the logs do not show them. The code
at tag `csit-2026` behaves like version 1.4.0.0. The three variants of 2026-07-15 ran on code that was
not yet committed, so their exact build cannot be named.

The log `tm-log-20260716-fourway-batch.txt.gz` covers both series of 2026-07-16 and 2026-07-17: the
eight cells of the threshold sweep and the twelve four-way runs. All twenty used the same jar.

## File types

| File | Content |
|---|---|
| `sinkthrottle-<variant>-<throttle>-<stamp>.csv` | one row per phase: A baseline, B stall, C recovery |
| the same name with `.meta.json` | parameters of the run, job arguments, counters at the end; for variant 1 only the job type, latency and phases |
| the same name with `.series.json` | Prometheus samples, one every 5 s; for variant 1 only CPU, `bp_max_ms` and level |
| the same name with `.driver.out`, `.driver.err` | output of the load generator |
| the same name with `.png` | quick plot made by `plot_sinkthrottle.py` |
| `calibration-latency-<stamp>.csv` | one row per step of added latency |
| `threshold-sweep-summary-<stamp>.csv` | one row per cell of the sweep |
| `fourway-30m-<stamp>.csv`, `.agg.csv` | one row per run; mean and standard deviation per job type |
| `results-adaptive-provenance-<stamp>.csv` | a 2-minute smoke run before the second four-way series |
| `tm-log-*.txt` | TaskManager log with the decisions of the controller |

The three variants of Table I are `backpressure-provenance-latency-20260715T011658Z` (variant 1),
`adaptive-provenance-latency-20260715T013529Z` (variant 2, CPU and heap) and
`busy-ablation-latency-20260715T015314Z` (variant 3, busy time of one node). Other files with
`backpressure-provenance` in the name are other runs of the same controller: the sweep cells, the control
run and the repeats named below.

## Columns

| Column | Meaning |
|---|---|
| `arm` | variant of the controller, as in the file name |
| `signal`, `probe_scope` | signal and set of nodes the backpressure job was started with. The CPU and heap controller does not use them |
| `to_summary`, `to_none`, `escalate_polls`, `cooldown_polls` | thresholds and counters of the controller |
| `phase`, `minutes` | phase of the run and its length |
| `throttle`, `latency_ms`, `sink`, `batch_size` | how the store was slowed, added latency in ms, address of the store, records per bulk request |
| `cpu_tm_pct`, `cpu_jm_pct` | mean CPU load of the TaskManager and the JobManager process, % |
| `heap_used_mb` | mean used heap of the TaskManager, MB |
| `bp_max_ms` | mean over time of the largest backpressure among the non-terminal nodes, ms/s |
| `bp_prov_ms`, `backpressure_ms` | backpressure of the provenance node, mean over its instances, ms/s |
| `bp_source_ms`, `bp_window_ms` | backpressure of the source node and the window node, largest instance, ms/s |
| `saturation` | `bp_max_ms` / 1000 |
| `busy_window_ms`, `busy_ms`, `idle_window_ms`, `idle_ms` | busy and idle time of the window node, mean over its instances, ms/s |
| `throughput_rps` | records per second read by the window node |
| `prov_level`, `prov_level_mean` | mean provenance level: 2 DETAILED, 1 SUMMARY, 0 NONE |
| `prov_switches`, `pct_detailed`, `pct_summary`, `pct_none` | number of level changes and share of time at each level |
| `kafka_alerts` | alerts written during the run |
| `os_prov_docs`, `os_agg_docs` | provenance documents and aggregated readings added to OpenSearch |
| `end_consumer_lag` | end offset of the input topic minus the last committed offset, read after the job was cancelled. Offsets are committed with checkpoints, so the value includes the records read since the last checkpoint. In the twelve runs of Table II, where the store was not slowed, it is 95 000 to 195 745 |
| `dropped`, `degraded` | records the generator could not send; `True` if there were any |
| `restarts`, `status` | restarts of the job; result of the run |
| `*_mean`, `*_sd` | mean and standard deviation over the runs of one job type |
| `job_id`, `job_name` | Flink job id and name; the id links a row to the log |
| `job_type`, `rep`, `run_id` | job type, number of the repetition, stamp of the run |
| `rps`, `sensors`, `anomaly_share` | target rate, number of sensors, share of anomalous sensors |
| `reps_ok` | number of runs behind a mean |

In `threshold-sweep-summary-*.csv` `cell` names the setting, `note` says why it is in the sweep and `csv` is
the file of the run. The prefixes `A_`, `B_`, `C_` name the phase, `esc` and `cool` are
the two counters. The note of cell T3, "BASELINE (published C2 point)", means the working point of
the stall experiment, 0.30/0.50.

## Things to know

- **Time.** The stamp in a file name and in `run_id` is local time (UTC+3), although it ends in `Z`. The
  columns `start_utc` and `end_utc` and the times inside the logs are real UTC. One file name is an
  exception: the stamp of `tm-log-20260729T201742Z-smoke.txt` is UTC.
- **`NaN`** means that the query returned nothing. In the trials `full-provenance-none` and
  `full-provenance-batch1` the queries for the nodes were wrong. In variant 2 `bp_prov_ms` is empty because
  the nodes of that job had no fixed names. On 2026-07-15 the CPU and heap job did not
  export its level, and the no-provenance and full-provenance jobs never do. In the `fourway-30m-*` files
  `prov_switches` is 0 for such a job: 0 next to `NaN` in `prov_level_mean` means not measured.
- **Backpressure of 2026-07-15.** In the calibration, the trials and the three variants the queries for
  `bp_max_ms` and `bp_source_ms` also covered the source node of the controller. Later runs leave it out.
- **Files that end early.** The runs `...T010634Z` and `...T011422Z` were stopped soon after the start
  and have only the output of the generator. No number of the article uses them.
- **Variant 1** (`...T011658Z`) has no CSV. The run script stopped with an error at the end, so only the
  time series, a short `.meta.json`, the output of the generator and the plot remain. The controller log
  of the three variants was not kept either.
- **Legend of the `.png` files.** "Study-1 signal" is the CPU signal of the first article, "Study-2
  signal" is the backpressure signal of the second.
- **Extra runs of 2026-07-15.** `full-provenance-none`, `full-provenance-batch1` and
  `full-provenance-latency` are trials of the throttle. The first two had only anomalous sensors, from the
  first second, and gave no alerts. `...T094506Z` is a short repeat of variant 1
  after a code fix.
- The first four-way series has no level switches for `adaptive-provenance`, because that job did
  not export its level then. The controller did switch; the log shows it.
