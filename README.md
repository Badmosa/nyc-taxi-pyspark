# NYC Taxi Trip Analysis with PySpark

This is an analysis of **24 million NYC yellow taxi trips** (January to June 2025), built with PySpark and run locally on a laptop. It covers data cleaning, joins, window functions, a data-quality check and a benchmark of three Spark optimizations.

![Taxi demand by hour](charts/chart_trips_by_hour.png)

## Highlights

- **Cleaned 24,083,384 trips down to 21,838,452** (9.3% removed). My first filter removed 26.8%. A rule check showed one filter, `passenger_count`, caused most of the loss, so I relaxed it.
- **Demand peaks at 6 pm** (1.49M trips) and is lowest at 4 am (152K).
- **Manhattan accounts for 87% of pickups.**
- **Airport pickups pay far more:** $63.74 on average at JFK and $43.96 at LaGuardia, against $15.82 for Manhattan pickups.
- **Trips grew 25% from January to May**, and the average fare rose from $17.92 to $20.70 by June.
- **Tip data is only reliable in Manhattan and Queens.** In Brooklyn and the Bronx about three in four trips have payment type 0 (neither card nor cash), only about 2% are cash, and nearly all card trips show a $0 tip.
- **Benchmark:** a broadcast join was about 3x faster than a sort-merge join, partition pruning was about 3x faster, and caching was about 3x *slower* on 4 GB of memory.

## Contents

1. [Tech stack](#tech-stack)
2. [Dataset](#dataset)
3. [Project structure](#project-structure)
4. [How to run it](#how-to-run-it)
5. [Step 1: Cleaning](#step-1-cleaning)
6. [Step 2: Finding the filter that deleted my data](#step-2-finding-the-filter-that-deleted-my-data)
7. [Step 3: Analysis](#step-3-analysis)
8. [Step 4: Charts](#step-4-charts)
9. [Step 5: Can the tip data be trusted?](#step-5-can-the-tip-data-be-trusted)
10. [Step 6: Benchmark](#step-6-benchmark)
11. [Problems I hit on Windows](#problems-i-hit-on-windows)
12. [What I learned](#what-i-learned)

## Tech stack

- PySpark 4.3.0 in local mode
- Python 3.12 and Java 17 or newer (Spark needs Java)
- Parquet for storage
- Windows, VS Code, Git and GitHub

## Dataset

Source: the NYC Taxi and Limousine Commission (TLC) Trip Record Data page: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

- **Yellow Taxi Trip Records** (Parquet), January to June 2025: six files, 24,083,384 rows.
- **Taxi Zone Lookup Table** (CSV): maps each zone ID to a borough and zone name.

Every file has the same columns, including the new 2025 `cbd_congestion_fee`. I used the pickup and dropoff times, trip distance, fare, tip, total amount, payment type and the pickup zone ID.

## Project structure

```
nyc-yellow-taxi-trips-analysis/
├── data/                   zone lookup CSV (the taxi Parquet files are downloaded here)
├── scripts/
│   └── download_data.py    downloads the six 2025 taxi files
├── src/
│   ├── spark_session.py    the Spark session (and Windows setup) every script uses
│   ├── rules.py            feature columns and cleaning rules, shared by the scripts and tests
│   ├── clean.py            applies the rules and writes the clean trips
│   ├── rule_check.py       counts how many rows each rule removes
│   ├── analysis.py         zone join and the five aggregations
│   ├── tip_check.py        tests whether tip data can be trusted
│   └── benchmark.py        join, cache and partition-pruning timings
├── tests/
│   └── test_rules.py       unit tests for the features and cleaning rules
├── images/                 result tables as images
├── charts/                 charts
├── main.py                 first look at the data: schema, row count, sample rows
├── requirements.txt
└── README.md
```

The taxi data (about 410 MB) and the cleaned output in `output/clean_trips` are not stored in the repo.

## How to run it

**1. Install**

```
pip install -r requirements.txt
```

You also need Java 17 or newer. Check with `java -version`.

**2. Get the data**

```
python scripts/download_data.py
```

This downloads the six yellow taxi Parquet files (January to June 2025) into `data/`. You can also download them by hand from the TLC page above, named `yellow_tripdata_2025-01.parquet` to `yellow_tripdata_2025-06.parquet`.

**3. Run the tests**

```
pytest
```

The tests build tiny DataFrames and check each cleaning rule and feature column, so they run in seconds without the real data.

**4. Run the scripts in this order**

```
python main.py              # optional: prints the schema, row count and a few sample rows
python src/clean.py         # must run first: writes output/clean_trips
python src/rule_check.py
python src/analysis.py
python src/tip_check.py
python src/benchmark.py     # takes 5 to 15 minutes
```

Run everything from the project root so paths like `data/...` and `output/...` resolve. On Windows you need the extra setup described in [Problems I hit on Windows](#problems-i-hit-on-windows).

**Spark session**

Every script gets its session from `src/spark_session.py`: local mode, 4 GB of driver memory and 16 shuffle partitions. `analysis.py`, `tip_check.py` and `benchmark.py` use `local[4]` instead of `local[*]` to leave memory headroom.

## Step 1: Cleaning

`src/clean.py` reads the six monthly files as one dataset and adds these columns (defined in `src/rules.py`):

- trip duration in minutes and average speed in mph
- pickup hour, day of week and month
- tip percentage (card payments only, because cash tips are not recorded)

It then filters out bad records and writes the result as Parquet, partitioned by month, to `output/clean_trips`.

A trip is kept if it:

- starts between January and June 2025
- lasts 1 to 180 minutes
- covers 0.1 to 100 miles
- has a fare of $1 to $500 and a total amount above $0
- has an empty passenger count or at most 6 passengers
- uses valid zone IDs (1 to 265)
- averages under 80 mph

![Cleaning summary](images/cleaning_summary.png)

About 9% of trips were removed. The first version removed 26.8%, which is a lot for taxi data. The next step explains why.

## Step 2: Finding the filter that deleted my data

Instead of guessing, `src/rule_check.py` counts how many rows each filter fails on its own, using the original thresholds.

![Rule check](images/rule_check.png)

The `passenger_count` rule failed 23.1% of all rows, far more than any other rule (all the others are under 6%). Many 2025 trips have an empty or zero passenger count, and I never use that column, so those trips were being thrown away for no reason.

The empty values are not random gaps. All 5.4M trips with no passenger count also have payment type 0 and no rate code, so they are one kind of record rather than gaps scattered across all trips.

I relaxed the rule to allow empty values (up to 6 passengers). That cut the removed share from 26.8% to 9.3%. A row can fail more than one rule, so the shares in the table do not add up to the total removed.

## Step 3: Analysis

`src/analysis.py` reads the clean trips and joins them with the zone lookup table to get each pickup's borough and zone name. The zone table has about 265 rows, so the join is a **broadcast join**: Spark copies the small table to every worker instead of shuffling 21.8M rows. The script then runs five aggregations. The top-3-per-hour table uses a **window function** (`row_number` over each hour).

### Trips, fares and tips by hour

![Trips, fares and tips by pickup hour](images/by_hour.png)

Demand peaks at 6 pm (about 1.49M trips) and is lowest at 4 am (about 152K). Average fares rise in the early morning (4 to 6 am), probably because a larger share of those trips are airport runs. The tip column includes every borough, so treat it as approximate (see [Step 5](#step-5-can-the-tip-data-be-trusted)).

### Top 10 pickup zones

![Top 10 pickup zones](images/top_zones.png)

Upper East Side South has the most pickups (about 1.0M). JFK Airport and LaGuardia Airport rank 4th and 9th, and their average fares ($63.74 and $43.96) are far above the $13 to $19 typical of the Manhattan zones.

### Summary by borough

![Summary by pickup borough](images/by_borough.png)

Manhattan accounts for about 87% of pickups. Queens has far fewer trips, but they are much longer and pricier, driven by the two airports. Do not read anything into the Brooklyn and Bronx tip figures: tips are barely recorded there.

### Top 3 pickup zones for each hour

![Top 3 pickup zones for each hour](images/top3_zones_per_hour.png)

The busiest zone changes through the day. East Village and West Village lead late at night, JFK Airport shows up in the early morning, Upper East Side leads the morning and early afternoon, and Midtown Center leads the evening.

### Monthly trips and revenue

![Monthly trips and revenue](images/by_month.png)

Trips grew from 3.23M in January to a peak of 4.04M in May (about +25%), and the average fare rose from $17.92 to $20.70 over the same period. Revenue is the sum of the total amount paid, in dollars.

## Step 4: Charts

![Taxi demand by hour](charts/chart_trips_by_hour.png)

![Top 10 pickup zones](charts/chart_top_zones.png)

![Monthly trend](charts/chart_monthly_trend.png)

![Airport vs Manhattan fares](charts/chart_airport_vs_manhattan.png)

An airport pickup pays about 3 to 4 times the Manhattan average: $43.96 at LaGuardia is 2.8x the $15.82 Manhattan average, and $63.74 at JFK is 4.0x.

## Step 5: Can the tip data be trusted?

The borough summary showed an average tip of only 6.7% in Brooklyn and 1.0% in the Bronx, against 26.1% in Manhattan. Before treating that as a finding, `src/tip_check.py` checks how each borough's trips were paid (only card tips are recorded) and how many card trips show a $0 tip.

![Tip data quality by borough](images/tip_check.png)

Only 23% of Brooklyn trips and 25% of Bronx trips were paid by card, against 72% in Manhattan. Cash is not the gap: it is about 2% of trips in both boroughs. About 75% of Brooklyn trips and 73% of Bronx trips have payment type 0, which is neither card nor cash, against 17% in Manhattan. Among the card trips that do exist, 71% in Brooklyn and 95% in the Bronx show a $0 tip, against 5% in Manhattan.

That points to tips not being captured properly there, not to people not tipping. The low averages are a data-recording issue, so tip percentage analysis is limited to Manhattan and Queens.

## Step 6: Benchmark

`src/benchmark.py` times three common optimizations on the 21.8M clean trips. Each test runs three times, alternating between the two options so neither gets a warm-up advantage, and the table shows the **median** plus every run. Green rows are the faster option in each pair.

1. **Join type:** a sort-merge join (shuffles the big table) against a broadcast join of the small zones table.
2. **Caching:** three aggregations on the same joined data, with and without `persist`.
3. **Partition pruning:** reading all six monthly folders against reading only June.

![Benchmark results](images/benchmark.png)

- **Broadcast join: about 3x faster** (6.6s against 22.1s). It was faster in all three runs. Copying 265 rows to every worker is far cheaper than shuffling 21.8M trips.
- **Caching made things about 3x slower here** (43.0s against 14.5s). Caching pays off when the data is expensive to recompute and fits in memory. These queries are fast, and keeping 21.8M rows in 4 GB of memory forces Spark to spill to disk, so filling the cache costs more than it saves. This is a result for this setup and these queries, not a rule against caching.
- **Partition pruning: about 3x faster** (0.7s against 2.4s). The data is partitioned by month, so a query filtered to June reads one folder instead of six.

Caveats: timings vary (test 2a ranged from 10.1s to 33.7s, which is why I use medians), everything ran in local mode with 4 cores and 4 GB of driver memory, and adaptive query execution was switched off so Spark could not change the join type. Only the relative differences matter, not the absolute times.

## Problems I hit (on Windows)

These cost me time, so they are here in case they help someone else.

**1. Spark crashed with `Invalid Spark URL: spark://HeartbeatReceiver@Dell_Vostro`.** My computer name has an underscore, and Spark cannot handle underscores in hostnames. Fix: tell Spark to use localhost (this now lives in `src/spark_session.py`):

```python
import os
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"
```

and add `.config("spark.driver.host", "127.0.0.1")` and `.config("spark.driver.bindAddress", "127.0.0.1")` to the Spark session.

**2. `UnsatisfiedLinkError: NativeIO$Windows.access0` when reading files.** Spark needs two Windows helper files, `winutils.exe` and `hadoop.dll`. Fix: download them (for example from https://github.com/cdarlint/winutils, picking the folder closest to your Hadoop version), put them in `C:\hadoop\bin`, and set this before creating the Spark session (`src/spark_session.py` does it only on Windows):

```python
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
```

**3. `DIVIDE_BY_ZERO` errors.** Spark 4 stops on a division by zero instead of returning null. Fix: use `F.try_divide(a, b)`, which returns null when `b` is 0. I use it for speed and tip percentage.

**4. Out-of-memory errors with `.cache()`.** Caching the joined 21.8M rows on 4 GB of memory left no room for the aggregations. Fix: load only the columns each script needs (Parquet skips the rest), use `local[4]` instead of `local[*]`, and drop the cache. The benchmark measures this effect on purpose.

**5. Harmless warnings.** `FileNotFoundException ... yellow_tripdata_2025-*.parquet does not exist` is Spark checking for a metadata folder before reading the files, and the pandas 3.0 warning does not affect these scripts.

## What I learned

- Check which rule is removing data before trusting the output. One filter was silently deleting 23% of my rows.
- A number can look like a finding and be a data-recording problem. The Brooklyn and Bronx tips would have been a wrong headline.
- A broadcast join and partition pruning gave clear speedups here, and caching did not. Measure before assuming an optimization helps.
- Time every test several times and report the median. My first two benchmark runs of the same test differed by up to 5x.

## Author

Badmos Adesola Ayomide, Data Engineer.
[LinkedIn](https://linkedin.com/in/badmosayomide) · [Portfolio](https://datascienceportfol.io/badmosayomide02)