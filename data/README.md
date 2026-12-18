# Data

Raw and curated data are not committed to Git (see `.gitignore`).
Run `python -m scripts.fetch_data` to download the public source files
into `data/raw/`; the pipeline writes curated Parquet to
`data/curated/yellow_taxi_trips/`, partitioned by `pickup_month`.

Sources (NYC Taxi & Limousine Commission, public):
- Dataset page: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
- https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-02.parquet
- https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-03.parquet
- https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
