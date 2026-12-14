#!/usr/bin/env python3
"""Emite las tablas del informe desde las salidas de consolidar.py."""
import argparse
from collections import defaultdict
import csv
from pathlib import Path
from statistics import median

parser = argparse.ArgumentParser()
parser.add_argument("graphics", type=Path)
parser.add_argument("output", type=Path)
args = parser.parse_args()
tables = []


def read(name):
    path = args.graphics / (name + ".csv")
    if not path.exists():
        return []
    with path.open() as stream:
        return list(csv.DictReader(stream))


def number(value, decimals=3):
    return f"{float(value):.{decimals}f}".replace(".", "{,}")


def group(rows, columns):
    groups = defaultdict(list)
    for row in rows:
        groups[tuple(row[column] for column in columns)].append(row)
    return sorted(groups.items())


def med(rows, key):
    return median(float(row[key]) for row in rows)


def table(title, header, rows):
    if not rows:
        return
    cells = [" & ".join(row) + r" \\" for row in [header, *rows]]
    tables.append("\n".join([r"\paragraph{" + title + "}", r"\begin{center}",
                             r"\begin{tabular}{ll" + "r" * (len(header) - 2) + "}",
                             r"\toprule", cells[0], r"\midrule", *cells[1:],
                             r"\bottomrule", r"\end{tabular}", r"\end{center}"]))


def profile(name):
    return {"cluster-hdfs": "Clúster", "local-disco-local": "Local",
            "local-hdfs-distribuido": "Local con HDFS", "cluster": "Clúster", "local": "Local"}[name]


metrics = read("metricas")
reg = [(key, rows) for key, rows in group(metrics, ("consulta", "perfil")) if key[0] in {"Q1", "Q2"}]
cls = [(key, rows) for key, rows in group(metrics, ("consulta", "perfil")) if key[0] in {"Q3", "Q4"}]
table("Regresión en test", ["Consulta", "Perfil", "RMSE", "MSE", "MAE", "$R^2$", "RMSE base"],
      [[model, profile(mode), *(number(med(rows, key)) for key in ("rmse", "mse", "mae", "r2", "base_rmse"))]
       for (model, mode), rows in reg])
table("Clasificación en test", ["Consulta", "Perfil", "Accuracy", "Precisión", "Recall", "F1", "Acc. base"],
      [[model, profile(mode), *(number(med(rows, key)) for key in ("accuracy", "precision", "recall", "f1",
                                                                   "base_accuracy"))]
       for (model, mode), rows in cls])
table("Matriz de confusión, primera repetición medida", ["Consulta", "Perfil", "VP", "FP", "FN", "VN"],
      [[model, profile(mode), *(rows[0][key] for key in ("tp", "fp", "fn", "tn"))] for (model, mode), rows in cls])
speed = read("speedup")
table("Tiempo de pared y speedup", ["Consulta", "Rep. clúster/local", "Clúster (s)", "Local (s)", "Speedup"],
      [[row["consulta"], row["n_cluster"] + "/" + row["n_local"],
        *(number(row[key], 2) for key in ("cluster_s", "local_s", "speedup"))] for row in speed])
if speed:
    faster = [row["consulta"] for row in speed if float(row["speedup"]) > 1]
    slower = [row["consulta"] for row in speed if float(row["speedup"]) < 1]
    equal = [row["consulta"] for row in speed if float(row["speedup"]) == 1]
    if faster:
        tables.append("El clúster obtuvo un menor tiempo en " + ", ".join(faster) + ".")
    if slower:
        tables.append("El perfil local obtuvo un menor tiempo en " + ", ".join(slower) + ".")
    if equal:
        tables.append("Los tiempos medianos coincidieron en " + ", ".join(equal) + ".")
    if min(int(row[key]) for row in speed for key in ("n_cluster", "n_local")) < 3:
        tables.append("Con el número de repeticiones disponible, la comparación describe estas corridas.")
if reg:
    difference = [(model, med(rows, "base_rmse") - med(rows, "rmse")) for (model, mode), rows in reg
                  if mode.startswith("cluster")]
    if len(difference) == 2 and all(delta > 0 for _, delta in difference):
        best = max(difference, key=lambda pair: pair[1])
        tables.append(f"Ambos regresores redujeron el RMSE frente a la media de train en clúster. "
                      f"{best[0]} obtuvo la mayor reducción, {number(best[1])} kg.")
if cls:
    clusters = [(model, rows[0]) for (model, mode), rows in cls if mode.startswith("cluster")]
    for model, row in clusters:
        tables.append(f"{model} detectó {row['tp']} de {int(row['tp']) + int(row['fn'])} "
                      f"casos positivos en test en la primera repetición de clúster.")
q3_phases = [row for row in read("corridas") if row["consulta"] == "Q3"]
if q3_phases:
    tables.append("En Q3, la preparación incluye la lectura y la carga en caché. "
                  "El ajuste abarca el entrenamiento y la validación de los bosques candidatos.")
table("Fases de Q3, mediana de las repeticiones medidas",
      ["Consulta", "Perfil", "Preparación (s)", "Ajuste (s)", "Evaluación (s)"],
      [[model, profile(mode), *(number(med(rows, key), 2) for key in
                                ("preparacion_s", "ajuste_s", "evaluacion_s"))]
       for (model, mode), rows in group(q3_phases, ("consulta", "perfil"))])
if q3_phases:
    tables[-1] = r"\enlargethispage{17mm}" + "\n" + tables[-1]
executor_groups = group(read("ejecutores"), ("consulta", "perfil", "host"))
table("Tareas exitosas por ejecutor, mediana de las repeticiones",
      ["Consulta", "Perfil / host", "Tareas", "Tiempo (ms)", "CPU (ms)"],
      [[model, f"{profile(mode)} / {host}", number(med(rows, "tareas"), 0),
        number(med(rows, "executor_run_ms"), 0), number(med(rows, "executor_cpu_ns")/1e6, 1)]
       for (model, mode, host), rows in executor_groups])
table("CPU y memoria por VM, mediana de los promedios", ["Consulta", "Perfil / VM", r"vCPU 0 (\%)", r"vCPU 1 (\%)", "RAM (MiB)"],
      [[model, f"{profile(mode)} / {host}", *(number(med(rows, key), 1)
         for key in ("cpu0", "cpu1", "media_ram_mib"))]
       for (model, mode, host), rows in group(read("recursos"), ("consulta", "perfil", "host"))])
args.output.write_text("\n\n".join(tables) + "\n")
