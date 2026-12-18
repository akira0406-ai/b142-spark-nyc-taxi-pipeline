# Architecture — B142 NYC Taxi Spark Pipeline

```
TLC CloudFront (public)
  yellow_tripdata_2024-01.parquet ┐
  yellow_tripdata_2024-02.parquet ├─► align_schema() ─► unionByName
  yellow_tripdata_2024-03.parquet ┘        │
  taxi_zone_lookup.csv ─────────────► load_zones()
                                            │
                              quality_counts()  (named rules, one pass)
                                            │
                              clean()  filter + dedupe + fill surcharges
                                            │
                              enrich() join pickup/dropoff zones,
                                       derive hour/weekend/duration/speed/
                                       tip %/airport flag/payment name
                                            │
                    ┌───────────────────────┴───────────────────────┐
                    ▼                                               ▼
        data/curated/yellow_taxi_trips/              Spark SQL analytics
        Parquet partitioned by pickup_month          results/*.csv
                                                             │
                                                      matplotlib charts
                                                      results/figures/*.png
```

Design choices:
- **Schema alignment before union**: monthly files may add columns
  (e.g. `airport_fee`) or change types (`passenger_count` as double).
  `align_schema` adds missing columns as null and casts to one schema.
- **Named cleaning rules**: every dropped row is explained by a rule;
  counts are printed and saved in `results/metrics.json`.
- **Left joins for zones**: trips with unknown zone IDs are kept and
  counted, not silently dropped.
- **Parquet partitioned by month**: columnar, compressed, and month
  partitions let later queries skip whole folders.
- **Spark SQL for analytics**: aggregations are declarative SQL over a
  temp view; small results are saved as CSV for charts/report.
