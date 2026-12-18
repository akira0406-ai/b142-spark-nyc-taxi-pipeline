# B142 Video Script (3–5 minutes) — read this while screen-recording

Total target: about 4 minutes. Speak slowly. Show each screen as you say it.
Record with QuickTime Player: File → New Screen Recording. Upload unlisted
to YouTube or share via OneDrive, then put the link in the report first page
and in the repo README.

## 0:00–0:30 — Introduction (show report title page or README top)
"Hello, my name is Jubayer Omor Faraz. This is my B142 Data Integration
individual project. I built a big-data pipeline in Apache Spark. It takes
messy New York yellow taxi trip data, cleans it, joins it with taxi zone
names, saves it as Parquet, and produces insights about when and where
people travel."

## 0:30–1:00 — Dataset (show dataset URLs in README)
"The data comes from the New York City Taxi and Limousine Commission.
I used three monthly files, January to March 2024, plus the taxi zone
lookup table. Together that is 9.55 million trips, 9.10 million after cleaning, so it is too big
to handle comfortably in a spreadsheet, which is why Spark is a good tool.
The direct download links are in the README and the report."

## 1:00–1:45 — Pipeline design (show src/pipeline.py, scroll slowly)
"The pipeline has four stages. First, extract: download the three Parquet
files and the zone CSV. Second, align schemas: monthly files can have
different columns and types, so my code adds missing columns and casts
everything to one common schema before joining the months together.
Third, clean and integrate: I remove impossible trips, for example
negative fares or trips outside the period, then join pickup and dropoff
zone names and boroughs. Fourth, load: the clean data is saved as Parquet,
partitioned by month."

## 1:45–2:45 — Run it (show Terminal, run command, show output)
"Now I run the whole pipeline with one command: python -m scripts.run_all.
Spark reads the raw files, reports how many rows fail each cleaning rule,
writes the curated Parquet, and runs Spark SQL analytics: trips by month,
by hour, by borough, top zones, top routes, and payment types."
(If the run takes long, say: "While it runs, note the data-quality counts
printed here — every removed row is explained by a named rule."
You may pause the recording and resume when it finishes, but say so.)

## 2:45–3:45 — Results and insights (show charts in results/figures)
"Here are the main findings. First, demand peaks at 6pm, with about
659 thousand pickups in the quarter, while traffic is slowest at 5pm at
only 10 miles per hour. Second, almost 90 percent of pickups are in
Manhattan, and the busiest zone is Midtown Center. Third, airport trips
are only 9 percent of trips but average 76 dollars, more than three times
other trips, so airport coverage matters most for revenue."
"These insights are actionable: a taxi company can position cars where and
when demand is highest, and airport trips are worth more per trip."

## 3:45–4:15 — Tests and conclusion (show pytest output)
"Finally, four automated tests check the cleaning rules, schema alignment,
the zone join, and the Spark SQL analytics on a small example. To conclude:
the pipeline turns 9.55 million messy records into 9.10 million clean ones into clean, analysis-ready
Parquet with documented quality rules. Future work would add more months,
streaming data, and a dashboard. Thank you."

## Recording checklist
- [ ] Close personal tabs/notifications; zoom text so code is readable
- [ ] Test microphone with 10 seconds first
- [ ] Keep total length 3–5 minutes (check before uploading)
- [ ] Upload unlisted (YouTube) or shared link (OneDrive); test link logged out
- [ ] Put video link on report first page AND in README before final commit
