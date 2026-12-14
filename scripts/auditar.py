#!/usr/bin/env python3
"""Contrasta predicciones, métricas, controles de catálogo y archivos de entrega."""
import argparse
import gzip
import hashlib
import json
import math
from pathlib import Path


def read_one(file):
    return json.loads(file.read_text().splitlines()[0])


def output_rows(directory):
    for part in sorted(directory.glob("part-*.json.gz")):
        with gzip.open(part, "rt") as stream:
            yield from map(json.loads, stream)


def same(a, b):
    return math.isclose(a, b, rel_tol=1e-8, abs_tol=1e-8)


def audit_run(run):
    model = run.parent.name
    execution = read_one(run / "modelo/ejecucion.jsonl")
    metric = read_one(run / "modelo/metricas.jsonl")
    n = 0
    confusion = dict.fromkeys(("tp", "fp", "tn", "fn"), 0)
    se = ae = sy = sy2 = 0.0
    for row in output_rows(run / "predicciones"):
        y, prediction = row["label"], row["prediction"]
        assert math.isfinite(y) and math.isfinite(prediction), run
        n += 1
        if model in {"Q1", "Q2"}:
            err = prediction - y
            se += err * err
            ae += abs(err)
            sy += y
            sy2 += y * y
        else:
            assert {y, prediction} <= {0.0, 1.0}, run
            key = ("t" if y == prediction else "f") + ("p" if prediction == 1 else "n")
            confusion[key] += 1
    assert n == execution["test"], (run, n, execution["test"])
    if model in {"Q1", "Q2"}:
        assert same(metric["mse"], se/n) and same(metric["rmse"], math.sqrt(se/n)), run
        assert same(metric["mae"], ae/n) and same(metric["r2"], 1 - se/(sy2 - sy*sy/n)), run
    else:
        assert all(metric[key] == value for key, value in confusion.items()), (run, confusion)
        tp, fp, tn, fn = map(confusion.__getitem__, ("tp", "fp", "tn", "fn"))
        expected = {
            "accuracy": (tp + tn) / n,
            "precision": tp / (tp + fp) if tp + fp else 0.0,
            "recall": tp / (tp + fn) if tp + fn else 0.0,
            "f1": 2 * tp / (2 * tp + fp + fn) if tp + fp + fn else 0.0,
        }
        assert all(same(metric[key], value) for key, value in expected.items()), run
    return execution, metric


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("batch")
    parser.add_argument("--repeticiones", type=int, default=1)
    args = parser.parse_args()
    root = args.root
    zip_path = root / "datos/sien-2026-I.zip"
    manifest = read_one(root / "evidencias/ingesta-zip.log")
    with zip_path.open("rb") as archive:
        digest = hashlib.file_digest(archive, "sha256").hexdigest()
    assert digest == manifest["sha256"]
    for table in ("raw-pt", "nutricion_pt", "rechazos"):
        parquet = root / "datos/parquet" / table
        parts = list(parquet.glob("part-*.parquet"))
        assert parts and (parquet / "_SUCCESS").exists(), parquet
        for part in parts:
            with part.open("rb") as stream:
                assert stream.read(4) == b"PAR1", part
                stream.seek(-4, 2)
                assert stream.read(4) == b"PAR1", part
    for name in ("informe.pdf", "presentacion/Sustentacion-CC531A.pptx"):
        assert (root / name).stat().st_size > 5000
    assert (root / "verificacion/huellas-cluster.txt").read_bytes() == \
        (root / "verificacion/huellas-local.txt").read_bytes()
    checksums = set()
    for item in ("Q1", "Q2", "Q3", "Q4"):
        first_measured = None
        curves = root / "graficos" / f"{item}.png"
        assert curves.stat().st_size > 1000, curves
        for profile in ("cluster", "local"):
            for rep in ["calentamiento", *(f"r{i+1}" for i in range(args.repeticiones))]:
                run = root / "resultados" / args.batch / profile / item / rep
                assert (run / "estado").read_text().strip() == "0", run
                execution, metric = audit_run(run)
                checksums.add((run / "codigo.sha256").read_text().split()[0])
                assert (execution["train"], execution["validation"], execution["test"]) == (925505, 203666, 217254)
                assert execution["lote"] == "2026-I" and execution["semilla"] == 531
                assert execution["particiones"] == 8 and execution["spark"] == "3.5.8"
                assert (root / "eventos" / execution["app_id"]).stat().st_size > 0
                if rep != "calentamiento":
                    if first_measured is None:
                        first_measured = (execution["seleccion"], metric)
                    assert execution["seleccion"] == first_measured[0], run
                    assert all(same(value, first_measured[1][key]) for key, value in metric.items()), run
                print(f"{item} {profile} {rep} {execution['test']} predicciones cotejadas")
    assert len(checksums) == 1, checksums
    print(f"ZIP SHA-256 {digest}. Parquet, vistas, eventos, gráficos, PDF y presentación verificados.")


if __name__ == "__main__":
    main()
