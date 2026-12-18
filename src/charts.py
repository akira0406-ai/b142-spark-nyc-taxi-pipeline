import csv

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from src.config import FIGURES_DIR, RESULTS_DIR

plt.rcParams.update({"figure.dpi": 150, "font.size": 10})


def read_rows(name):
    with (RESULTS_DIR / f"{name}.csv").open() as handle:
        return list(csv.DictReader(handle))


def hourly_chart():
    rows = read_rows("hourly_demand")
    hours = [int(r["pickup_hour"]) for r in rows]
    trips = [int(r["trips"]) / 1e6 for r in rows]
    speed = [float(r["avg_speed_mph"]) for r in rows]
    fig, ax = plt.subplots(figsize=(9, 4.2))
    ax.bar(hours, trips, color="#2f6f9f", label="Trips (millions)")
    ax.set_xlabel("Pickup hour of day")
    ax.set_ylabel("Trips (millions)")
    ax2 = ax.twinx()
    ax2.plot(hours, speed, color="#c0392b", marker="o", linewidth=2, label="Avg speed (mph)")
    ax2.set_ylabel("Average speed (mph)")
    ax.set_title("Demand peaks in the evening; traffic is slowest in the afternoon")
    fig.tight_layout()
    fig.savefig(FIGURES_DIR / "hourly_demand.png")
    plt.close(fig)


def top_zones_chart():
    rows = read_rows("top_pickup_zones")[:10][::-1]
    fig, ax = plt.subplots(figsize=(9, 4.6))
    ax.barh([r["pickup_zone"] for r in rows],
            [int(r["trips"]) / 1e3 for r in rows], color="#2f6f9f")
    ax.set_xlabel("Pickups, Jan-Mar 2024 (thousands)")
    ax.set_title("Top 10 pickup zones")
    fig.tight_layout()
    fig.savefig(FIGURES_DIR / "top_pickup_zones.png")
    plt.close(fig)


def borough_chart():
    rows = [r for r in read_rows("pickup_borough") if r["pickup_borough"] not in ("Unknown", "")]
    fig, ax = plt.subplots(figsize=(8, 4.2))
    ax.bar([r["pickup_borough"] for r in rows],
           [float(r["share_pct"]) for r in rows], color="#27ae60")
    ax.set_ylabel("Share of pickups (%)")
    ax.set_title("Yellow taxi pickups are concentrated in Manhattan")
    fig.tight_layout()
    fig.savefig(FIGURES_DIR / "pickup_borough_share.png")
    plt.close(fig)


def monthly_chart():
    rows = read_rows("monthly_summary")
    fig, ax = plt.subplots(figsize=(8, 4.2))
    ax.bar([r["pickup_month"] for r in rows],
           [int(r["trips"]) / 1e6 for r in rows], color="#8e44ad")
    ax.set_ylabel("Trips (millions)")
    ax.set_title("Monthly trips after cleaning")
    fig.tight_layout()
    fig.savefig(FIGURES_DIR / "monthly_trips.png")
    plt.close(fig)


def make_charts():
    FIGURES_DIR.mkdir(parents=True, exist_ok=True)
    hourly_chart()
    top_zones_chart()
    borough_chart()
    monthly_chart()
    print(f"Charts written to {FIGURES_DIR}")
