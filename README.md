# B142 Data Integration — NYC Yellow Taxi Spark Pipeline

Individual project: a big-data ETL pipeline in Apache Spark (PySpark) that
takes messy raw New York City yellow taxi trip records, cleans and
integrates them with taxi zone names, saves curated Parquet, and produces
Spark SQL analytics and charts.

- **Report:** PDF submitted on Canvas (under 3,000 words, Harvard referencing)
- **Video demonstration (3–5 min):** https://drive.google.com/file/d/1krFx9ZrkaMWUcrGBq0ggyvt7Y5jT-TDn/view?usp=sharing
- **Repository:** https://github.com/akira0406-ai/b142-spark-nyc-taxi-pipeline

## Dataset

NYC Taxi & Limousine Commission (TLC) Yellow Taxi Trip Records,
January–March 2024, plus the Taxi Zone Lookup table. Public data, direct
URLs:

- Dataset page: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
- https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-02.parquet
- https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-03.parquet
- https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv

> Dataset check: [TO CONFIRM — searched B142 exercise materials on Canvas
> for taxi/TLC/New York and did not find this dataset used there.]

## What the pipeline does

1. **Extract** — downloads three monthly Parquet files (~9 million trips)
   and the zone lookup CSV (`scripts/fetch_data.py`).
2. **Align schemas** — monthly files can differ in columns/types;
   `align_schema()` adds missing columns and casts to one common schema,
   then months are combined with `unionByName`.
3. **Clean** — named, documented rules (missing keys, out-of-period
   pickups, impossible duration/distance/passengers, negative money,
   unknown payment type), exact-duplicate removal, surcharge nulls filled
   with 0. Rule-by-rule failure counts are printed and saved.
4. **Integrate & transform** — left-join pickup/dropoff zone, borough and
   service zone; derive pickup hour/month/weekend, trip duration, average
   speed, tip percentage, airport-trip flag, payment type name.
5. **Load** — curated Parquet partitioned by `pickup_month` in
   `data/curated/yellow_taxi_trips/` (not committed to Git).
6. **Analytics** — nine Spark SQL queries (monthly, hourly, borough, top
   zones, top routes, payment, airport vs other, weekend vs weekday, fare
   statistics) saved to `results/*.csv`, charts in `results/figures/`.

See `docs/architecture.md` for the diagram and design choices.

## Setup (macOS)

Spark runs on the Java Virtual Machine, so Java 17 or 21 must be installed
in addition to Python (3.11+; developed against Python 3.14 on macOS and
verified on Python 3.12).

```bash
# 1. Install Java 21 (one time). With Homebrew:
brew install openjdk@21
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
java -version   # should show 21
# No Homebrew? Download Temurin JDK 21 for macOS from adoptium.net,
# install it, then run the export line above.

# 2. Python environment
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Run

```bash
python -m scripts.run_all     # download + pipeline + charts
python -m pytest -q           # 4 tests
```

Outputs: `data/curated/` Parquet, `results/*.csv`,
`results/metrics.json`, `results/figures/*.png`.

## Results

Verified run (Spark 4.1.4, Java 21, local mode):

- Raw rows: **9,554,778** (Jan–Mar 2024) + 265 zone lookup rows
- Curated rows after cleaning: **9,103,358** (451,420 removed, 4.7%)
- Largest quality issues: implausible distance 216,016; negative/zero
  money 138,200; implausible passenger count 106,030; missing passenger
  count/rate code 751,962 (kept as null); out-of-period pickups 21
- Total recorded revenue $250.6m; median fare $13.11; median trip
  1.75 miles / 12.2 minutes
- Demand peaks at 18:00 (659,342 pickups in the quarter); slowest
  traffic at 17:00 (10.0 mph average)
- Manhattan = 89.9% of pickups; Queens trips average $72.54 (airports)
  vs Manhattan $23.12; top zone Midtown Center (436,512)
- Airport trips: 9.3% of trips, $76.45 average vs $22.51 for others
- Credit card 78.1% of trips (avg recorded tip $4.20); cash 13.8%
  (cash tips not recorded)
- 4 tests passing; full pipeline runtime about 5 minutes on a
  constrained 1.5-CPU workspace (faster on a typical laptop)

Full outputs in `results/` (CSVs, `metrics.json`, figures).

## Project structure

```
src/config.py        paths, months, dataset URLs
src/fetch.py         download with verified HTTPS (certifi)
src/pipeline.py      schema alignment, cleaning, joins, Spark SQL, load
src/charts.py        matplotlib charts from analytics CSVs
scripts/             fetch_data / run_pipeline / run_all entry points
tests/               cleaning, schema, join/feature, Spark SQL tests
results/             analytics CSVs, metrics.json, figures
docs/architecture.md design diagram and choices
```

## Limitations

Local Spark mode on one machine (same code scales to a cluster);
three months of one taxi fleet only; cash tips are not recorded in TLC
data, so tip analysis covers card payments; zone IDs 264/265 are
unknown/outside NYC; cleaning thresholds are documented judgement calls.
