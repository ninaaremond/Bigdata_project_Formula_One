# Silver to Gold Transformation

## 1. Purpose of the Gold layer

The Gold layer turns the cleaned and validated Silver datasets into analytical tables that directly support the Formula One research question:

> **How have Formula 1 performance and competitive dynamics evolved between 1950 and 2025 across drivers, constructors, qualifying sessions, circuits and race reliability?**

Silver provides consistent, typed and quality-checked datasets. Gold combines these datasets, aggregates them at analytical levels, derives performance indicators and stores the results in tables that are easier to query and interpret.

The current implementation uses **PySpark** to read Silver Parquet data from S3, perform joins and aggregations, run quality checks, and write Gold Parquet tables back to S3.

## 2. Input data and storage

The Gold scripts read from:

```text
s3a://<BUCKET>/formula1/silver/
```

They write their outputs to:

```text
s3a://<BUCKET>/formula1/gold/
```

The bucket is obtained from the `KUBERNETES_NAMESPACE` environment variable. The scripts use `user-n-remondelli-ece` as a fallback value when the variable is not set.

The Silver layer contains the cleaned and typed datasets produced by the Bronze-to-Silver process:

- `results`
- `qualifying`
- `races`
- `drivers`
- `driver_standings`
- `constructors`
- `constructor_standings`
- `circuits`

The Gold scripts do not all need every Silver table. Each script reads only the tables required for its analytical purpose.

### Historical coverage

The analysis period depends on the availability of each source dataset:

| Data | Period used |
|---|---:|
| Race calendar and results | 1950–2025 |
| Driver performance and standings | 1950–2025 |
| Constructor championship standings | 1958–2025 |
| Qualifying sessions | 1994–2025 |

The constructor championship started in 1958, while the qualifying dataset used by this project starts in 1994. These limits are reflected in the corresponding Gold scripts rather than filling unavailable historical data with artificial values.

## 3. General transformation workflow

Each Gold script follows the same general processing pattern:

1. **Create a Spark session** and configure access to the S3-compatible storage.
2. **Read the required Silver Parquet tables** from the Silver prefix.
3. **Filter the historical period** when a table has a limited period of availability.
4. **Prepare and join the data** using the relevant identifiers, such as `season`, `round`, `driver_id` and `constructor_id`.
5. **Aggregate records** at the grain required by the analytical table.
6. **Calculate derived indicators**, such as rates, averages, rankings and year-to-year changes.
7. **Inspect the schema and sample records** to make the output understandable and reviewable.
8. **Run quality checks**, including row counts, duplicate-key checks and consistency checks.
9. **Write one Gold Parquet dataset** to S3 using overwrite mode.
10. **Read the output back from S3** and compare the persisted row count with the pre-write count.

The current scripts use `coalesce(1)` before writing. This produces a single data part file for each Gold output, which is practical for these relatively small analytical datasets.

## 4. Current Gold tables

The current implementation contains four Gold tables, built by scripts `04` to `07`.

### 4.1 Season Overview — `season_overview`

**Script:** `src/spark/04_gold_season_overview.py`

**Grain:** one row per season.

**Silver inputs:**
- `races`
- `results`
- `circuits`

The script creates three season-level aggregates:

- **Calendar:** number of races, distinct circuits and host countries.
- **Season grid:** number of race entries, distinct drivers and constructors.
- **Winners:** number of distinct race-winning drivers and constructors.

These aggregates are joined into one season-level table. The script also derives the decade and the average number of entries per race.

**Main output columns:**

| Column | Meaning |
|---|---|
| `season` | Championship season |
| `decade` | Decade associated with the season |
| `races` | Number of races in the season |
| `circuits` | Number of distinct circuits used |
| `host_countries` | Number of distinct host countries |
| `entries` | Number of driver-result entries |
| `entries_per_race` | Average number of entries per race |
| `drivers` | Number of distinct drivers |
| `constructors` | Number of distinct constructors |
| `winning_drivers` | Number of distinct race-winning drivers |
| `winning_constructors` | Number of distinct race-winning constructors |

**Analytical purpose:** describe how the championship calendar and competitive field have evolved over time.

**Destination:**

```text
s3a://<BUCKET>/formula1/gold/season_overview/
```

### 4.2 Driver Performance — `driver_performance`

**Script:** `src/spark/05_gold_driver_performance.py`

**Grain:** one row per driver and season.

**Silver inputs:**
- `results`
- `drivers`
- `driver_standings`
- `qualifying`

The script aggregates race results by `season` and `driver_id`, then enriches the result with driver information, official championship standings and pole-position counts.

It derives:
- race participations, wins, podiums and Top 10 finishes;
- classified finishes and DNFs;
- race points, average finish position and best finish position;
- win, podium, DNF and finish rates;
- points per race participation;
- championship position, official championship points, championship wins and champion flag;
- a season ranking based on race wins, then podiums;
- the number of pole positions.

Qualifying data is only available from 1994 in this dataset. Consequently, `pole_positions` is `NULL` before 1994 and `qualifying_data_available` indicates whether qualifying data is available for that season. From 1994 onwards, a driver with no pole position is assigned zero.

The script also uses a Spark window partitioned by driver and ordered by season to compare each driver's current season with their **previous observed participation season**. It stores the previous season, the number of years between the two participations, and changes in win rate, podium rate, points per race, championship position and average finish position. The previous observed season is not necessarily the immediately preceding calendar year.

**DNF definition used in this script:** a result is treated as a classified finish when its status is `Finished` or matches `+N Lap(s)`. Pre-start statuses (such as DNS or DNQ) and disqualifications are excluded from the DNF count. Other non-classified statuses are counted as DNFs. The DNF rate uses race-result participations as its denominator.

**Important points-comparison limitation:** this version retains raw race points, official championship points and points per race. It does **not** yet calculate the season-relative normalization metrics needed to compare points performance across different historical scoring systems (for example, points relative to that season's champion). Raw points from different eras should therefore not be interpreted as directly equivalent.

**Destination:**

```text
s3a://<BUCKET>/formula1/gold/driver_performance/
```

### 4.3 Constructor Performance — `constructor_performance`

**Script:** `src/spark/06_gold_constructor_performance.py`

**Grain:** one row per constructor and season, from 1958 to 2025.

**Silver inputs:**
- `results`
- `constructors`
- `constructor_standings`

The script aggregates constructor race results by `season` and `constructor_id`, joins the official constructor championship standings and adds constructor metadata.

It derives:
- race entries (driver/car result rows) and distinct Grands Prix entered;
- race wins, podiums and Top 10 finishes;
- race points, average finish position and best finish position;
- win rate and podium rate;
- official championship position, points and wins;
- championship points per Grand Prix;
- championship points share and a constructor dominance index;
- the points gap between the first- and second-placed constructors;
- the points gap between each constructor and the champion.

The script also calculates decade-level indicators and joins them back to the same constructor-season table. These include decade race entries, Grands Prix entered, wins, podiums, championship titles, average points share, average season dominance, a decade dominance index and a decade dominance rank.

**Interpretation of the relative indicators:**
- `constructor_dominance_index` compares a constructor's official championship points with the highest constructor points total in the same season. The season leader is 100.
- `championship_points_share_pct` measures the constructor's share of all constructor championship points in that season.
- `decade_dominance_index` compares a constructor's average season points share within a decade with the highest such average in that decade. The decade leader is 100.

The decade average is based on the seasons in which the constructor appears in the championship standings. These relative measures are more suitable for historical comparisons than adding raw championship points across eras, although they remain measures of relative championship performance rather than a reconstruction of a common points system.

**Rate denominators:** win rate uses distinct Grands Prix entered; podium rate uses constructor race entries (car/driver entries), since a constructor can have more than one car finish on the podium in a race.

**Destination:**

```text
s3a://<BUCKET>/formula1/gold/constructor_performance/
```

### 4.4 Qualifying Analysis — `qualifying_analysis`

**Script:** `src/spark/07_gold_qualifying_analysis.py`

**Grain:** one row per qualifying entry, identified by season, round and driver.

**Period:** 1994–2025.

**Silver inputs:**
- `qualifying`
- `results`
- `races`
- `drivers`
- `constructors`

The script joins each qualifying record to the corresponding race result using `season`, `round` and `driver_id`. It then adds race, driver and constructor information.

It derives:
- qualifying position;
- starting-grid position from the race result;
- final race position;
- `position_change`, calculated as qualifying position minus race position;
- positions gained and positions lost;
- whether a pole position was converted into a race win;
- whether the driver finished in the Top 10;
- race points and race status;
- Q1, Q2 and Q3 qualifying times when available.

A season-level pole-conversion summary is also calculated and printed in the execution logs. It contains the number of pole positions, the number converted into wins and the pole conversion rate. **This summary is not currently written as a separate Gold table**; the persisted output is the detailed `qualifying_analysis` table.

**Destination:**

```text
s3a://<BUCKET>/formula1/gold/qualifying_analysis/
```

## 5. Gold output summary

| Gold table | Grain | Period | Main analytical focus |
|---|---|---:|---|
| `season_overview` | Season | 1950–2025 | Championship calendar and field evolution |
| `driver_performance` | Driver × season | 1950–2025 | Individual performance and career evolution |
| `constructor_performance` | Constructor × season | 1958–2025 | Constructor performance and relative dominance |
| `qualifying_analysis` | Driver × race | 1994–2025 | Qualifying position versus race outcome |

Each script writes one Gold table. Intermediate DataFrames and summaries may be created during processing, but they are not additional persisted Gold datasets unless explicitly stated above.

## 6. Data quality and validation

The Gold scripts perform checks before and/or after writing. The checks are designed to detect changes in the expected table grain, accidental row multiplication during joins, missing reference records and invalid calculated rates.

Examples include:

- one row per season in `season_overview`;
- one row per `(season, driver_id)` in `driver_performance`;
- one row per `(season, constructor_id)` in `constructor_performance`;
- one row per `(season, round, driver_id)` in `qualifying_analysis`;
- preservation of source race-result or qualifying-entry counts;
- win, podium, DNF and finish rates staying between 0 and 100%;
- checking that driver and constructor reference data was successfully joined;
- re-reading the written Parquet dataset and comparing its row count with the DataFrame before writing.

The execution logs are stored in:

```text
evidence/spark_evidence/
```

They provide the recorded schemas, sample rows, quality-check results and write confirmations for the current runs.

### Observed checks in the supplied project evidence

The evidence included with the project records the following results:

| Table | Rows written | Notable validation result |
|---|---:|---|
| `season_overview` | 76 | Season uniqueness, race totals and entry totals passed |
| `driver_performance` | 3,106 | Unique driver-season keys, participation preservation and rate checks passed |
| `constructor_performance` | 940 | Unique constructor-season keys and race-entry preservation passed; one NULL-related check was marked `CHECK` |
| `qualifying_analysis` | 10,973 | Unique qualifying keys passed; 7 qualifying entries had no matching race result and were marked `CHECK` |

A `CHECK` result is not silently treated as a pass. It should be investigated and documented before considering the relevant validation fully clean.

## 7. How to run the Gold transformations

Run the scripts from the project root in the configured Onyxia PySpark environment, after the required Silver Parquet datasets are available in S3:

```bash
spark-submit src/spark/04_gold_season_overview.py
spark-submit src/spark/05_gold_driver_performance.py
spark-submit src/spark/06_gold_constructor_performance.py
spark-submit src/spark/07_gold_qualifying_analysis.py
```

To keep an execution log as project evidence, redirect the output, for example:

```bash
spark-submit src/spark/05_gold_driver_performance.py \
  > evidence/spark_evidence/05_gold_driver_performance_evidence.txt 2>&1
```

The scripts use overwrite mode. Running a script again replaces the corresponding Gold output directory.

## 8. Current scope and next steps

The current Gold implementation covers the season overview, driver performance, constructor performance and qualifying-versus-race analysis.

The overall research question also mentions circuits, nationalities and race reliability. Dedicated Gold datasets for those dimensions are **not included among the current scripts `04` to `07` in this project version** and would need to be implemented as additional transformations.

Other useful future improvements include:
- adding season-relative driver points metrics to support comparisons across historical scoring systems;
- investigating the seven qualifying records without a matching race result;
- investigating the NULL-related validation check recorded for constructor performance;
- persisting additional aggregate outputs only when they are needed as independent queryable datasets.

The Gold layer is therefore an analytical layer built on top of Silver: it does not replace the cleaned source tables, but organizes their information into purpose-specific datasets for historical analysis and querying.
