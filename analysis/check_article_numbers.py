"""Recompute the numbers of the second article from data/ and print them next to the published values.

For the first article only the arithmetic of Table 2 is checked, from the published Table 1.

    python analysis/check_article_numbers.py

Needs only the Python standard library (3.9 or newer). Exit code 1 if a value differs
from the article and the difference is not one of the known ones named below.

Status words in the output:
  ok        equal to the article at the precision the article prints
  known     differs, and the reason is stated on the same line
  DIFFERS   differs, reason unknown
  no data   printed in the article, but the raw data of this value was not kept
"""
import csv
import datetime as dt
import json
import math
import statistics as st
import sys
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

DATA = Path(__file__).resolve().parent.parent / "data"
STALL = DATA / "2026-07-15-sinkthrottle"
SWEEP = DATA / "2026-07-16-threshold-sweep"
FOURWAY_FIRST = DATA / "2026-07-16-fourway-30m"
FOURWAY = DATA / "2026-07-29-fourway-rerun"
CONTROL = DATA / "2026-08-08-probe-scope"

VARIANT_1 = "sinkthrottle-backpressure-provenance-latency-20260715T011658Z"
VARIANT_2 = "sinkthrottle-adaptive-provenance-latency-20260715T013529Z"
VARIANT_3 = "sinkthrottle-busy-ablation-latency-20260715T015314Z"
CONTROL_RUN = "sinkthrottle-backpressure-provenance-latency-20260808T005501Z"

counts = {"ok": 0, "known": 0, "DIFFERS": 0, "no data": 0}


def report(name, value, published, known=None):
    """Compare a number with the published string at the precision of that string."""
    if value is None:
        status, shown = "no data", "-"
    elif isinstance(value, str):
        status, shown = ("ok" if value == published else "DIFFERS"), value
    else:
        digits = len(published.split(".")[1]) if "." in published else 0
        step = Decimal(1).scaleb(-digits)
        rounded = Decimal(repr(float(value))).quantize(step, ROUND_HALF_UP)
        shown = f"{value:.{digits + 2}f}"
        status = "ok" if rounded == Decimal(published) else "DIFFERS"
    if status == "DIFFERS" and known:
        status = "known"
    counts[status] += 1
    note = f"   ({known})" if known and status in ("known", "no data") else ""
    print(f"  {name:<62} {shown:>12}   article {published:>10}   {status}{note}")


def rows(path):
    with open(path, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def load(path):
    with open(path, encoding="utf-8-sig") as f:
        return json.load(f)


def series(result):
    """Prometheus range result -> sorted (time, value); several series are merged by maximum."""
    if isinstance(result, dict):
        result = [result]
    by_time = {}
    for one in result or []:
        for t, v in one.get("values") or []:
            v = float(v)
            if v == v:
                by_time[float(t)] = max(by_time.get(float(t), v), v)
    return sorted(by_time.items())


def mean_between(points, start, end):
    return st.mean(v for t, v in points if start <= t <= end)


def switches(points):
    return [(t, b) for (_, a), (t, b) in zip(points, points[1:]) if a != b]


def epoch(text):
    """ISO time of the CSV (UTC, up to 7 decimals) -> whole seconds, as the run scripts query it."""
    whole = text.rstrip("Z").split(".")[0]
    return math.floor(dt.datetime.fromisoformat(whole).replace(tzinfo=dt.timezone.utc).timestamp())


def phases(path):
    return {r["phase"][0]: r for r in rows(path)}


def first_article():
    print("\nFirst article (tag tapr-2026), Table 2 and ratios from the published Table 1")
    print("  Raw data of these 30 runs does not exist. This checks the arithmetic of the article only.")
    table = {}
    for r in rows(DATA / "tapr-published-runs.csv"):
        table.setdefault((r["job_type"], r["minutes"]), []).append(r)
    published = {
        ("adaptive-provenance", "3"): ("18.25", "35.44"),
        ("full-provenance", "3"): ("35.58", "41.86"),
        ("no-provenance", "3"): ("5.49", "52.78"),
        ("adaptive-provenance", "15"): ("19.03", "40.07"),
        ("full-provenance", "15"): ("38.27", "51.57"),
        ("no-provenance", "15"): ("4.81", "29.07"),
        ("adaptive-provenance", "30"): ("7.92", "35.20"),
        ("full-provenance", "30"): ("41.40", "24.05"),
        ("no-provenance", "30"): ("4.60", "48.40"),
    }
    cpu = {}
    for key, (cpu_text, heap_text) in published.items():
        group = table[key]
        # Decimal keeps halves exact, so 7.915 rounds the way a reader does by hand.
        cpu[key] = sum(Decimal(r["cpu_mean_pct"]) for r in group) / len(group)
        heap = sum(Decimal(r["heap_mean_pct"]) for r in group) / len(group)
        label = f"{key[0]}, {key[1]} min (n={len(group)})"
        report(label + ", CPU %", cpu[key], cpu_text)
        report(label + ", heap %", heap, heap_text)
    for job, texts in (("adaptive-provenance", ("3.3", "4.0", "1.7")),
                       ("full-provenance", ("6.5", "8.0", "9.0"))):
        for minutes, text in zip(("3", "15", "30"), texts):
            report(f"{job} / no-provenance, {minutes} min",
                   cpu[(job, minutes)] / cpu[("no-provenance", minutes)], text)


def calibration():
    print("\nSecond article (tag csit-2026), throttle calibration")
    table = rows(STALL / "calibration-latency-20260715T005132Z.csv")
    first, last = table[0], table[-1]
    report("saturation without added latency", float(first["saturation"]), "0.000")
    report("saturation at 12 000 ms", float(last["saturation"]), "1.000")
    report("CPU % without added latency", float(first["cpu_tm_pct"]), "47.0")
    report("CPU % at 12 000 ms", float(last["cpu_tm_pct"]), "20.3")


def table_1():
    print("\nTable I, phase means (A baseline / B stall / C recovery)")
    raw = load(STALL / (VARIANT_1 + ".series.json"))
    cpu, bp, level = (series(raw[k]) for k in ("cpu_tm_pct", "bp_max_ms", "prov_level"))
    minutes = load(STALL / (VARIANT_1 + ".meta.json"))["phases_min"]
    # The CSV of variant 1 was lost, so its phase bounds are the planned minutes from the first sample.
    start = min(p[0][0] for p in (cpu, bp, level))
    bounds, at = {}, start
    for phase in "abc":
        bounds[phase.upper()] = (at, at + 60 * minutes[phase])
        at += 60 * minutes[phase]
    for phase, c, b, busy in zip("ABC", ("44.9", "15.6", "31.8"), ("0", "698", "97"),
                                 ("190", "687", "243")):
        report(f"variant 1, {phase}, CPU %", mean_between(cpu, *bounds[phase]), c)
        report(f"variant 1, {phase}, max backpressure, ms/s", mean_between(bp, *bounds[phase]), b)
        report(f"variant 1, {phase}, busy, ms/s", None, busy, "the CSV of this run was lost")
    report("variant 1, level switches", str(len(switches(level))), "4")

    for name, run, texts in (
        ("variant 2", VARIANT_2, (("28.7", "18.5", "20.5"), ("0", "799", "147"), ("93", "804", "186"))),
        ("variant 3", VARIANT_3, (("36.8", "30.9", "79.6"), ("0", "876", "801"), ("189", "890", "808"))),
    ):
        table = phases(STALL / (run + ".csv"))
        for column, label, values in zip(("cpu_tm_pct", "bp_max_ms", "busy_window_ms"),
                                         ("CPU %", "max backpressure, ms/s", "busy, ms/s"), texts):
            for phase, text in zip("ABC", values):
                report(f"{name}, {phase}, {label}", float(table[phase][column]), text)
    table = phases(STALL / (VARIANT_3 + ".csv"))
    report("variant 3, B, backpressure of the probed node, ms/s", float(table["B"]["bp_prov_ms"]), "875.6")
    report("variant 3, B, busy of the window node, ms/s", float(table["B"]["busy_window_ms"]), "889.7")
    busy = [float(phases(STALL / (run + ".csv"))["A"]["busy_window_ms"]) / 1000 for run in (VARIANT_2, VARIANT_3)]
    report("busy ratio of the window node at baseline, smallest", min(busy), "0.09")
    report("busy ratio of the window node at baseline, largest", max(busy), "0.19")
    level = series(load(STALL / (VARIANT_3 + ".series.json"))["prov_level"])
    report("variant 3, level switches", str(len(switches(level))), "0")

    for name, run, lag in (("variant 2", VARIANT_2, "125000"), ("variant 3", VARIANT_3, "220000")):
        meta = load(STALL / (run + ".meta.json"))
        report(f"{name}, alerts", str(meta["kafka_alerts_produced"]), "1500")
        report(f"{name}, records left in Kafka at the end", str(meta["end_consumer_lag"]), lag)

    lost = "the controller log of this run was lost"
    for label, text in (("variant 1, first demotion, s after the throttle", "66"),
                        ("variant 1, second demotion, s after the throttle", "81"),
                        ("variant 1, first promotion, s after the throttle", "68"),
                        ("variant 1, second promotion, s after the throttle", "83"),
                        ("variant 1, saturation at the first demotion", "0.450"),
                        ("variant 1, saturation at the second demotion", "0.646"),
                        ("saturation at a demotion", "0.773"),
                        ("busy ratio at the same demotion", "0.096"),
                        ("variant 2, CPU spike at baseline", "0.528"),
                        ("variant 2, CPU at peak backpressure", "0.023"),
                        ("variant 2, smallest CPU spike at baseline", "0.53"),
                        ("variant 2, largest CPU spike at baseline", "0.61")):
        report(label, None, text, lost)
    for text in ("0.32", "0.45"):
        report("busy ratio, separate steady-load run", None, text, "no data of that run was kept")


def control_run():
    print("\nControl run, backpressure signal on one node")
    level = series(load(CONTROL / (CONTROL_RUN + ".series.json"))["prov_level"])
    report("level switches", str(len(switches(level))), "4")
    log = (CONTROL / "tm-log-20260808T005501Z-probescope-single.txt").read_text(encoding="utf-8-sig")
    report("level switches in the controller log", str(log.count("Control switch ->")), "4")


def figure_3():
    print("\nFig. 3 and the threshold sweep, mean provenance level per phase")
    published = {"T1": ("2.00", "0.262", "1.00"), "T2": ("2.00", "0.393", "1.05"),
                 "T3": ("2.00", "0.590", "1.38"), "T4": ("2.00", "0.393", "0.35"),
                 "T5": ("2.00", "0.525", "1.22"), "C1": ("2.00", "0.459", "1.24"),
                 "C2": ("2.00", "0.623", "1.22"), "C3": ("2.00", "0.459", "0.81")}
    returned = 0
    baseline_bp = []
    for cell in rows(SWEEP / "threshold-sweep-summary-20260716T213012Z.csv"):
        table = phases(SWEEP / cell["csv"])
        for phase, text in zip("ABC", published[cell["cell"]]):
            report(f"{cell['cell']} ({cell['toSummary']}/{cell['toNone']}, {cell['esc']}/{cell['cool']}), {phase}",
                   float(table[phase]["prov_level"]), text)
        baseline_bp.append(float(table["A"]["bp_max_ms"]))
        level = series(load(SWEEP / cell["csv"].replace(".csv", ".series.json"))["prov_level"])
        end = epoch(table["C"]["end_utc"])
        in_recovery = [(t, v) for t, v in level if epoch(table["C"]["start_utc"]) <= t <= end]
        returned += in_recovery[-1][1] == 2
        if cell["cell"] == "T4":
            report("T4, recovery mean", float(table["C"]["prov_level"]), "0.351")
            back = [t for t, v in switches(level) if v == 2 and t <= end][-1]
            print(f"  T4 is back at DETAILED {end - back:.0f} s before the end of recovery (article: about 20 s)")
    report("cells back at DETAILED at the end of recovery", str(returned), "8")
    report("largest baseline backpressure of the 8 cells", max(baseline_bp), "0")


def table_2():
    print("\nTable II, four job types, 3 x 30 min")
    table = {}
    for r in rows(FOURWAY / "fourway-30m-20260729T231827Z.csv"):
        table.setdefault(r["job_type"], []).append(r)
    everything = [r for group in table.values() for r in group]
    report("runs with status ok", str(sum(r["status"] == "ok" for r in everything)), "12")
    report("dropped records", str(sum(int(r["dropped"]) for r in everything)), "0")
    report("runs with 1500 alerts", str(sum(r["kafka_alerts"] == "1500" for r in everything)), "12")

    def cpu(job):
        values = [float(r["cpu_tm_pct"]) for r in table[job]]
        return st.mean(values), st.stdev(values)

    base, base_sd = cpu("no-provenance")
    # The article rounded values that the run script had already rounded to three decimals.
    twice = {("full-provenance", 0): "rounded twice: 41.0047, 41.005, 41.01",
             ("no-provenance", 1): "rounded twice: 0.1648, 0.165, 0.17",
             ("backpressure-provenance", 3): "rounded twice: 0.3148, 0.315, 0.32"}
    for job, texts in (("no-provenance", ("4.68", "0.17")),
                       ("adaptive-provenance", ("18.71", "2.18", "4.00", "0.49")),
                       ("full-provenance", ("41.01", "1.37", "8.76", "0.43")),
                       ("backpressure-provenance", ("41.40", "0.21", "8.85", "0.32"))):
        mean, sd = cpu(job)
        report(f"{job}, CPU %, mean", mean, texts[0], twice.get((job, 0)))
        report(f"{job}, CPU %, standard deviation", sd, texts[1], twice.get((job, 1)))
        if len(texts) > 2:
            ratio = mean / base
            report(f"{job} / no-provenance", ratio, texts[2])
            report(f"{job} / no-provenance, propagated deviation",
                   ratio * math.sqrt((sd / mean) ** 2 + (base_sd / base) ** 2), texts[3], twice.get((job, 3)))
    adaptive = table["adaptive-provenance"]
    sw = [int(r["prov_switches"]) for r in adaptive]
    report("adaptive-provenance, switches per run", f"{min(sw)}-{max(sw)}", "27-30")
    report("backpressure-provenance, switches per run",
           "/".join(r["prov_switches"] for r in table["backpressure-provenance"]), "0/0/0")
    detailed = [float(r["pct_detailed"]) for r in adaptive]
    report("adaptive-provenance, % of the run at DETAILED", f"{min(detailed):.0f}-{max(detailed):.0f}", "35-46")
    level = [float(r["prov_level_mean"]) for r in adaptive]
    report("adaptive-provenance, mean level", st.mean(level), "1.10")
    report("adaptive-provenance, mean level, standard deviation", st.stdev(level), "0.09")
    below = [100 - float(r["pct_detailed"]) for r in adaptive]
    report("adaptive-provenance, % of the run below DETAILED", f"{min(below):.0f}-{max(below):.0f}", "54-65")
    for job, text in (("adaptive-provenance", "2/3"), ("full-provenance", "3/3"), ("backpressure-provenance", "3/3")):
        report(f"{job}, runs with provenance of the anomalies",
               f"{sum(int(r['os_prov_docs']) > 0 for r in table[job])}/3", text)

    first = {r["job_type"]: float(r["cpu_tm_pct_mean"])
             for r in rows(FOURWAY_FIRST / "fourway-30m-20260716T225640Z.agg.csv")}
    drift = [cpu(job)[0] - first[job] for job in table]
    report("smallest change of mean CPU between the two series", max(drift), "-0.4")
    report("largest change of mean CPU between the two series", min(drift), "-4.1")


def terminal_node():
    print("\nBackpressure of the terminal node (window and sinks)")
    values = [float(r["bp_window_ms"]) for folder in (STALL, SWEEP, CONTROL)
              for path in sorted(folder.glob("sinkthrottle-*.csv")) for r in rows(path)]
    report(f"largest value in {len(values)} phase rows, ms/s", max(values), "0.000")


def main():
    first_article()
    calibration()
    table_1()
    control_run()
    figure_3()
    table_2()
    terminal_node()
    print("\nSummary: " + ", ".join(f"{v} {k}" for k, v in counts.items()))
    return 1 if counts["DIFFERS"] else 0


if __name__ == "__main__":
    sys.exit(main())
