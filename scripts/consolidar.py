#!/usr/bin/env python3
import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path
import statistics
import subprocess


def records(path):
    with path.open() as stream:
        for line in stream:
            if line.strip():
                if not line.endswith("\n"):
                    raise ValueError(f"Registro truncado en {path}")
                yield json.loads(line)


def first(path):
    return next(records(path))


def write_csv(out, name, rows):
    if not rows:
        return
    keys = list(dict.fromkeys(key for row in rows for key in row))
    with (out / f"{name}.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=keys)
        writer.writeheader()
        writer.writerows(rows)


def executors(log, profile):
    hosts = {}
    totals = defaultdict(lambda: defaultdict(int))
    for event in records(log):
        match = event.get("Event")
        if match == "SparkListenerExecutorAdded":
            hosts[event["Executor ID"]] = event["Executor Info"]["Host"]
        if match == "SparkListenerTaskEnd" and event["Task End Reason"]["Reason"] == "Success":
            info = event["Task Info"]
            row = totals[info["Executor ID"], info["Host"]]
            metric = event.get("Task Metrics") or {}
            row["tareas"] += 1
            row["executor_run_ms"] += metric.get("Executor Run Time", 0)
            row["executor_cpu_ns"] += metric.get("Executor CPU Time", 0)
            row["shuffle_lectura_bytes"] += sum(metric.get("Shuffle Read Metrics", {}).get(k, 0)
                                                for k in ("Local Bytes Read", "Remote Bytes Read"))
            row["entrada_bytes"] += metric.get("Input Metrics", {}).get("Bytes Read", 0)
    result = [dict(executor=executor, host=hosts.get(executor, host), **values)
              for (executor, host), values in sorted(totals.items())]
    if profile == "cluster":
        if len({row["host"] for row in result}) != 2 or any(r["executor"] == "driver" for r in result):
            raise ValueError(f"Se esperaban tareas exitosas en dos workers: {log}")
    elif len(result) != 1 or result[0]["executor"] != "driver":
        raise ValueError(f"Se esperaba un solo ejecutor local: {log}")
    return result


def plot(out, title, xlabel, ylabel, series, name, limits=""):
    if not series:
        return
    files = []
    for index, (label, values, style) in enumerate(series):
        location = out / f"{name}-{index}.dat"
        location.write_text("".join(f"{x} {y}\n" for x, y in values))
        color = ["#14657A", "#BA5629", "#6548A3", "#36925B", "#24243E", "#82521C"][index % 6]
        files.append(f"'{location.name}' using 1:2 with linespoints lw 2 pt {style} lc rgb '{color}' title '{label}'")
    script = f"""
set terminal pngcairo size 1000,530 enhanced font 'DejaVu Sans,12' background rgb '#ffffff'
set output '{name}.png'
set encoding utf8
set title '{title}' font ',16'
set xlabel '{xlabel}'
set ylabel '{ylabel}'
set grid ytics lc rgb '#dce5eb'
set key outside horizontal bottom center
{limits}
plot {', '.join(files)}
"""
    subprocess.run(["gnuplot"], input=script, encoding="utf-8", cwd=out, check=True)
    for index in range(len(series)):
        (out / f"{name}-{index}.dat").unlink()


def plot_model(out, name, title, xlabel, profiles, stages):
    if not {"cluster", "local"}.issubset(profiles):
        return
    script = [
        "set encoding utf8",
        f"set terminal pngcairo size 1400,{350 * len(stages) + 55} enhanced font 'DejaVu Sans,17'",
        f"set output '{name}.png'",
        f"set multiplot layout {len(stages)},2 title '{title}' font ',22'",
        "unset key", "set grid ytics lc rgb '#dce5eb'",
        f"set xlabel '{xlabel}'",
    ]
    for field, label in stages:
        series = [[(row["paso"], row[field]) for row in profiles[profile]]
                  for profile in ("cluster", "local")]
        steps = [x for values in series for x, _ in values]
        scores = [y for values in series for _, y in values]
        xpad = (max(steps) - min(steps)) * 0.05 or 1
        ypad = (max(scores) - min(scores)) * 0.08 or 0.01
        script.extend([
            f"set xrange [{min(steps)-xpad}:{max(steps)+xpad}]",
            f"set yrange [{min(scores)-ypad}:{max(scores)+ypad}]",
            f"set ylabel '{label}'",
        ])
        for profile, color, values in zip(("Clúster", "Local"), ("#14657A", "#BA5629"), series):
            script.extend([
                f"set title '{profile}'",
                f"plot '-' using 1:2 with linespoints lw 3 pt 7 lc rgb '{color}'",
                *(f"{x} {y}" for x, y in values), "e",
            ])
    script.append("unset multiplot")
    subprocess.run(["gnuplot"], input="\n".join(script) + "\n",
                   encoding="utf-8", cwd=out, check=True)


def plot_phases(out, models, runs):
    grouped = defaultdict(list)
    for run in runs:
        grouped[run["consulta"], run["perfil"]].append(run)
    if not all(grouped[model, profile] for model in models
               for profile in ("cluster-hdfs", "local-disco-local")):
        return
    script = [
        "set encoding utf8",
        "set terminal pngcairo size 1500,500 font 'DejaVu Sans,17'",
        "set output 'tiempos-fases.png'",
        "set multiplot layout 1,3",
        "set style data histograms",
        "set style histogram clustered gap 1",
        "set style fill solid border -1",
        "set yrange [0:*]", "set ylabel 'Segundos'",
        "set grid ytics lc rgb '#dce5eb'", "set key outside bottom center horizontal",
    ]
    for field, title in (("preparacion_s", "Preparación"),
                         ("ajuste_s", "Ajuste con validación"),
                         ("evaluacion_s", "Evaluación")):
        rows = [" ".join([model] + [str(statistics.median(run[field] for run in grouped[model, profile]))
                                   for profile in ("cluster-hdfs", "local-disco-local")])
                for model in models]
        script.extend([
            f"set title '{title}'",
            "plot '-' using 2:xtic(1) title 'Clúster' lc rgb '#14657A', "
            "'-' using 3:xtic(1) title 'Local' lc rgb '#BA5629'",
            *rows, "e", *rows, "e",
        ])
    script.append("unset multiplot")
    subprocess.run(["gnuplot"], input="\n".join(script) + "\n",
                   encoding="utf-8", cwd=out, check=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("runs", type=Path, help="Directorio que contiene los perfiles cluster/ y local/")
    parser.add_argument("events", type=Path, help="Directorio que contiene los logs de eventos por app ID")
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    models, summaries, resources, tasks = [], [], [], []
    curves, batches = defaultdict(dict), defaultdict(list)
    cpu_curves, mem_curves, local_cpu, local_mem = [], [], [], []
    titles = {
        "Q1": ("MLP", "Época", [("entrenamiento", "MSE de entrenamiento (kg²)"),
                                ("validacion", "MSE de validación (kg²)")]),
        "Q2": ("SVR lineal", "Iteración", [("entrenamiento", "Objetivo de entrenamiento"),
                                          ("validacion", "MSE de validación (kg²)")]),
        "Q3": ("Random Forest", "Árboles", [("entrenamiento", "Error de entrenamiento"),
                                            ("validacion", "Error de validación")]),
        "Q4": ("KNN", "Vecinos (k)", [("validacion", "Error de validación")]),
    }
    for status in sorted(args.runs.glob("*/*/r*/estado")):
        if status.read_text().strip() != "0":
            continue
        run = status.parent
        profile, model, rep = run.relative_to(args.runs).parts
        meta = first(run / "modelo/ejecucion.jsonl")
        meta["repeticion"] = rep
        summaries.append(meta)
        key = (model, profile)
        batches[key].append(meta["total_s"])
        scores = first(run / "modelo/metricas.jsonl")
        baseline = first(run / "modelo/referencia.jsonl")
        models.append(dict(consulta=model, perfil=meta["perfil"], repeticion=rep, **scores,
                           **{"base_" + k: v for k, v in baseline.items()}))
        if rep == "r1":
            curves[model][profile] = list(records(run / "modelo/curva.jsonl"))
        cut_start, cut_end = [(run / f"{name}.utc").read_text().strip()[:19] for name in ("inicio", "fin")]
        for monitor in sorted(run.glob("monitor-*.jsonl")):
            samples = [row for row in records(monitor) if cut_start <= row["t"][:19] <= cut_end]
            if not samples:
                continue
            host = samples[0]["host"]
            mem = [row["mem_used_kib"] / 1024 for row in samples]
            usage = {core: [row["cpu"][core] for row in samples] for core in samples[0]["cpu"]}
            resources.append(dict(consulta=model, perfil=profile, repeticion=rep, host=host,
                                  muestras=len(samples), media_ram_mib=statistics.mean(mem),
                                  pico_ram_mib=max(mem), **{k: statistics.mean(v) for k, v in usage.items()}))
            if model == "Q3" and rep == "r1":
                cpu_series, mem_series = (cpu_curves, mem_curves) if profile == "cluster" else (local_cpu, local_mem)
                mem_series.append((host, list(enumerate(mem)), 7))
                cpu_series.extend((f"{host} {core}", list(enumerate(values)), 7) for core, values in usage.items())
        event_path = args.events / meta["app_id"]
        if event_path.is_file():
            tasks.extend(dict(consulta=model, perfil=profile, repeticion=rep, app_id=meta["app_id"], **row)
                         for row in executors(event_path, profile))
    speed = []
    for model in titles:
        node, cluster = (batches[model, profile] for profile in ("local", "cluster"))
        if node and cluster:
            a, b = statistics.median(node), statistics.median(cluster)
            speed.append(dict(consulta=model, n_cluster=len(cluster), n_local=len(node),
                              cluster_s=b, local_s=a, speedup=a/b))
        title, xlabel, stages = titles[model]
        plot_model(args.out, model, title, xlabel, curves[model], stages)
    plot_phases(args.out, titles, summaries)
    plot(args.out, "CPU por vCPU durante Q3 en clúster", "Segundos de muestreo", "CPU activa (%)",
         cpu_curves, "monitor-cpu-q3", "set yrange [0:100]")
    plot(args.out, "RAM por VM durante Q3 en clúster", "Segundos de muestreo", "Memoria usada (MiB)",
         mem_curves, "monitor-ram-q3")
    plot(args.out, "CPU por vCPU durante Q3 en un nodo", "Segundos de muestreo", "CPU activa (%)",
         local_cpu, "monitor-cpu-q3-local", "set yrange [0:100]")
    plot(args.out, "RAM en master durante Q3 en un nodo", "Segundos de muestreo", "Memoria usada (MiB)",
         local_mem, "monitor-ram-q3-local")
    for name, rows in (("metricas", models), ("corridas", summaries), ("recursos", resources),
                       ("ejecutores", tasks), ("speedup", speed)):
        write_csv(args.out, name, rows)


if __name__ == "__main__":
    main()
