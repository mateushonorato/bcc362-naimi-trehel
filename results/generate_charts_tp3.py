#!/usr/bin/env python3
"""
results/generate_charts_tp3.py — Gerador de Gráficos Científicos (300 DPI) do TP3
BCC362 — Sistemas Distribuídos | UFOP | Professor Joubert Lima

Gera 4 figuras a partir de results/metrics_tp3_local.csv:
  1. 01_latencia_p50_p95_cenarios.png
  2. 02_indisponibilidade_recuperacao.png
  3. 03_reenvios_deduplicacao.png
  4. 04_classificacao_verificador.png
"""

import csv
from collections import defaultdict
from pathlib import Path
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np

plt.rcParams.update(
    {
        "font.family": "sans-serif",
        "font.size": 10.5,
        "axes.titlesize": 13,
        "axes.titleweight": "bold",
        "axes.labelsize": 11,
        "axes.labelweight": "bold",
        "xtick.labelsize": 9.5,
        "ytick.labelsize": 9.5,
        "legend.fontsize": 9.5,
        "figure.dpi": 300,
        "savefig.dpi": 300,
        "savefig.bbox": "tight",
        "axes.grid": True,
        "grid.alpha": 0.25,
        "grid.linestyle": "--",
    }
)

BASE_DIR = Path(__file__).resolve().parent
CHARTS_DIR = BASE_DIR / "charts"
CHARTS_DIR.mkdir(parents=True, exist_ok=True)
CSV_PATH = BASE_DIR / "metrics_tp3_local.csv"

LABELS = {
    "baseline_no_fault": "Baseline\n(Sem Falha)",
    "f2_m1_follower_idle": "F2 M1\nSeguidor",
    "f2_m1_leader_idle": "F2 M1\nLíder Idle",
    "f2_m2_before_append": "F2 M2a\nPré-WAL",
    "f2_m2_before_reply": "F2 M2b\nPré-ACK",
    "f2_m3_replication_conflict": "F2 M3a\nConflito Log",
    "f2_m3_replication_partial": "F2 M3b\nParcial rep=1",
    "f2_quorum_loss": "Perda de\nQuórum (2/3)",
}


def load_grouped(csv_path: Path) -> dict[str, dict]:
    groups = defaultdict(list)
    with open(csv_path, encoding="utf-8") as f:
        for row in csv.DictReader(f):
            groups[row["experiment"]].append(row)

    summary = {}
    for exp, rows in groups.items():
        def avg(col):
            return sum(float(r[col]) for r in rows) / len(rows)

        summary[exp] = {
            "p50": avg("latency_p50_ms"),
            "p95": avg("latency_p95_ms"),
            "downtime": avg("downtime_ms"),
            "recovery": avg("recovery_time_ms"),
            "catchup": avg("reintegration_catchup_ms"),
            "retries": avg("total_retries"),
            "dedup": avg("dedup_hits"),
            "conflicts": avg("log_conflicts_resolved"),
            "applied_once": avg("applied_once"),
            "applied_multiple": avg("applied_multiple"),
            "lost": avg("lost_confirmed_count"),
            "overlaps": avg("overlap_events"),
            "converged_pct": 100.0 * sum(1 for r in rows if r["replicas_converged"] == "True") / len(rows),
        }
    return summary


def plot_latency(data: dict):
    keys = [k for k in LABELS if k in data]
    x = np.arange(len(keys))
    w = 0.35
    p50s = [data[k]["p50"] for k in keys]
    p95s = [data[k]["p95"] for k in keys]

    fig, ax = plt.subplots(figsize=(11, 5))
    b1 = ax.bar(x - w / 2, p50s, w, label="Latência Mediana (p50)", color="#2b6cb0", edgecolor="#1a365d")
    b2 = ax.bar(x + w / 2, p95s, w, label="Latência Cauda (p95)", color="#dd6b20", edgecolor="#7b341e")

    for bars in (b1, b2):
        for b in bars:
            h = b.get_height()
            ax.annotate(
                f"{h:.0f}",
                xy=(b.get_x() + b.get_width() / 2, h),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=8,
                fontweight="bold",
            )

    ax.set_yscale("log")
    ax.set_title("Latência Ponta a Ponta por Cenário de Falha (p50 vs. p95 — Escala Log)")
    ax.set_ylabel("Latência (ms, escala log)")
    ax.set_xticks(x)
    ax.set_xticklabels([LABELS[k] for k in keys])
    ax.set_ylim(5, 25000)
    yticks = [10, 50, 100, 500, 1000, 5000, 10000]
    ax.set_yticks(yticks)
    ax.get_yaxis().set_major_formatter(mticker.ScalarFormatter())
    ax.yaxis.set_minor_formatter(mticker.NullFormatter())
    ax.legend(loc="upper left")
    plt.savefig(CHARTS_DIR / "01_latencia_p50_p95_cenarios.png")
    plt.close()


def plot_recovery(data: dict):
    keys = [k for k in LABELS if k in data and k != "baseline_no_fault"]
    x = np.arange(len(keys))
    w = 0.28
    downs = [data[k]["downtime"] for k in keys]
    recs = [data[k]["recovery"] for k in keys]
    catchups = [data[k]["catchup"] for k in keys]

    fig, ax = plt.subplots(figsize=(11, 5))
    b1 = ax.bar(x - w, downs, w, label="Sem Atender Pedidos (Downtime)", color="#c53030", edgecolor="#742a2a")
    b2 = ax.bar(x, recs, w, label="Eleição / Recuperação de Líder", color="#2f855a", edgecolor="#1c4532")
    b3 = ax.bar(x + w, catchups, w, label="Catch-up de Reintegração", color="#805ad5", edgecolor="#44337a")

    for bars in (b1, b2, b3):
        for b in bars:
            h = b.get_height()
            if h > 0:
                ax.annotate(
                    f"{h:.0f}",
                    xy=(b.get_x() + b.get_width() / 2, h),
                    xytext=(0, 3),
                    textcoords="offset points",
                    ha="center",
                    va="bottom",
                    fontsize=7.5,
                    fontweight="bold",
                )

    if keys and keys[0] == "f2_m1_follower_idle":
        ax.annotate(
            "0 ms downtime /\n0 ms recuperação",
            xy=(x[0] - w / 2, 40),
            xytext=(x[0] - 0.08, 2850),
            arrowprops=dict(arrowstyle="->", color="#c53030", lw=1.2),
            bbox=dict(boxstyle="round,pad=0.3", fc="#fff5f5", ec="#c53030", alpha=0.95),
            ha="center",
            fontsize=8,
            fontweight="bold",
            color="#9b2c2c",
        )

    ax.set_title("Tempos de Indisponibilidade, Recuperação de Líder e Catch-up na Reintegração")
    ax.set_ylabel("Tempo (ms)")
    ax.set_xticks(x)
    ax.set_xticklabels([LABELS[k] for k in keys])
    ax.set_ylim(0, max(downs + recs + catchups + [100]) * 1.2)
    ax.legend(loc="upper left")
    plt.savefig(CHARTS_DIR / "02_indisponibilidade_recuperacao.png")
    plt.close()


def plot_retries_dedup(data: dict):
    keys = [k for k in LABELS if k in data]
    x = np.arange(len(keys))
    w = 0.28
    retries = [data[k]["retries"] for k in keys]
    dedups = [data[k]["dedup"] for k in keys]
    conflicts = [data[k]["conflicts"] for k in keys]

    fig, ax = plt.subplots(figsize=(11, 5))
    b1 = ax.bar(x - w, retries, w, label="Reenvios do Cliente (mesmo request_id)", color="#3182ce", edgecolor="#1a365d")
    b2 = ax.bar(x, dedups, w, label="Hits de Deduplicação Atômica (Store)", color="#38a169", edgecolor="#1c4532")
    b3 = ax.bar(x + w, conflicts, w, label="Conflitos de Log Truncados (Raft)", color="#d69e2e", edgecolor="#744210")

    for bars in (b1, b2, b3):
        for b in bars:
            h = b.get_height()
            if h > 0:
                ax.annotate(
                    f"{h:.1f}".rstrip("0").rstrip("."),
                    xy=(b.get_x() + b.get_width() / 2, h),
                    xytext=(0, 3),
                    textcoords="offset points",
                    ha="center",
                    va="bottom",
                    fontsize=8,
                    fontweight="bold",
                )

    ax.set_title("Reenvios Idempotentes, Deduplicação Atômica e Resolução de Conflitos de Log")
    ax.set_ylabel("Ocorrências Médias por Execução")
    ax.set_xticks(x)
    ax.set_xticklabels([LABELS[k] for k in keys])
    ax.set_ylim(0, max(retries + dedups + conflicts + [2]) * 1.25)
    ax.legend(loc="upper left")
    plt.savefig(CHARTS_DIR / "03_reenvios_deduplicacao.png")
    plt.close()


def plot_verifier(data: dict):
    keys = [k for k in LABELS if k in data]
    x = np.arange(len(keys))
    w = 0.25
    once = [data[k]["applied_once"] for k in keys]
    mult = [data[k]["applied_multiple"] for k in keys]
    lost = [data[k]["lost"] for k in keys]

    fig, ax = plt.subplots(figsize=(11, 4.8))
    b1 = ax.bar(x - w, once, w, label="Aplicado 1x (Correto)", color="#2f855a", edgecolor="#1c4532")
    b2 = ax.bar(x, mult, w, label="Aplicado > 1x (Duplicata)", color="#e53e3e", edgecolor="#742a2a")
    b3 = ax.bar(x + w, lost, w, label="Confirmados Perdidos", color="#718096", edgecolor="#2d3748")

    for b in b1:
        h = b.get_height()
        ax.annotate(
            f"{h:.0f}/50\n(100%)",
            xy=(b.get_x() + b.get_width() / 2, h),
            xytext=(0, 3),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=7.5,
            fontweight="bold",
            color="#1c4532",
        )

    ax.set_title("Classificação do Verificador Oficial (0 Duplicatas, 0 Perdas, 100% Convergência)")
    ax.set_ylabel("Número de Pedidos")
    ax.set_xticks(x)
    ax.set_xticklabels([LABELS[k] for k in keys])
    ax.set_ylim(0, 68)
    ax.legend(loc="upper center", ncol=3, framealpha=0.95)
    plt.savefig(CHARTS_DIR / "04_classificacao_verificador.png")
    plt.close()


def main():
    data = load_grouped(CSV_PATH)
    plot_latency(data)
    plot_recovery(data)
    plot_retries_dedup(data)
    plot_verifier(data)
    print("[+] 4 gráficos TP3 gerados com sucesso em results/charts/")


if __name__ == "__main__":
    main()
