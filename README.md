# NYC Congestion-Fee Tracker

**Faisal Alkhelaiwi** · Data Engineering & Analytics · Tuwaiq Academy · December 2026

**5,584 taxi trips. One hour. Zero recorded congestion fees. What happened?**

I simulated a reporting outage in New York City yellow taxi data. The trips kept arriving, but the positive congestion fees disappeared from the messages. I built a pipeline to catch the problem, measure its impact and compare peak and off-peak activity without letting the outage distort the results.

[View the notebook](./Faisal_Alkhelaiwi_NYC_Congestion_Fees.ipynb) · [Open Google Colab](https://colab.research.google.com/)

## What I built

I used Python and Apache Kafka to replay taxi trips, processed messages in batches with PySpark and scheduled the pipeline with Apache Airflow. I built the reports with pandas and Matplotlib.

### Why I chose these two days

I started with **3.97 million trip records** in the April 2025 NYC yellow taxi file. I selected **Monday, April 14** and **Saturday, April 19** from the same week to compare a weekday with a weekend day. I compared pickup patterns and hourly congestion fees using the same six peak hours for both days.

I used the same 17-hour window on both dates, from **07:00 to midnight** in New York. This gave me **207,414 trips** (5.22% of the monthly file) before cleaning. After quality checks, **192,496 trips** remained for analysis. The comparison describes these two dates only.

| Measure | Result |
|---|---:|
| Trip records in the full April 2025 file | 3,970,553 |
| Trips selected across both dates, 07:00–midnight | 207,414 |
| Trips removed by quality checks | 14,918 |
| Trips included in the analysis | 192,496 |
| Half-hour windows | 68 |
| Alerts during the simulated outage | 4 |

I used each trip’s pickup time to assign it to a window. A trip that started at 12:29 belongs to the 12:00–12:30 window even if the pipeline received it after 12:30.

## How I found the missing fees

On Monday from noon until 13:00, I replaced each positive value of `cbd_congestion_fee` with `null` before sending the trip to Kafka. I left genuine zeros unchanged. I also tagged the affected messages with `simulated=True` so I could check the results afterward. The alert rules never read that tag.

### Why the order of operations mattered

If I had filled every missing fee with zero immediately, I would have lost the evidence of the outage. In PySpark, I recorded a flag first.

```python
trips = trips.withColumn("fee_missing", F.col("cbd_congestion_fee").isNull().cast("int"))
trips = trips.fillna({"cbd_congestion_fee": 0})
```

| Incoming fee | Missing flag | Amount used in the total |
|---|---:|---:|
| $0.75 | 0 | $0.75 |
| $0.00 | 0 | $0.00 |
| `null` | 1 | $0.00 |

I summed `fee_missing` to count the missing fees. Counting the flag column would have included both zeros and ones.

### What triggered the alerts

For every 30-minute window with at least 30 trips, I checked two conditions independently.

- **Low recorded payment share.** The share of trips with a positive fee falls below half the average of that day’s window shares so far, including the current window.
- **Missing fee data.** More than 1% of trips have a missing fee.

![Monday’s positive-fee share drops to zero from noon to 13:00 while Saturday’s stays near 75%.](./01_Fee_Alert.png)

| Monday window | Trips | Missing fees | Missing share | Positive-fee share | Low-share threshold |
|---|---:|---:|---:|---:|---:|
| 12:00–12:30 | 2,886 | 2,032 | 70.41% | 0% | 31.59% |
| 12:30–13:00 | 2,698 | 1,882 | 69.76% | 0% | 28.96% |

Both rules fired in both windows, producing **four alerts for one incident**. The daily running total stayed at **$11,520** for the entire hour. In the window starting at 13:00, the positive-fee share returned to 70%.

I withheld **4,037 fees** before cleaning. Other quality checks removed 123 of those trips. Among the 5,584 trips that remained in the affected hour, **3,914 had missing fees** and **1,670 had genuine zeros**. That distinction explains why the recorded total could stay flat while trips kept coming in.

## When were fees highest?

I ranked pickup hours by the number of valid trips across both dates. The six busiest hours fell between **14:00 and 20:00**. The busiest hour was 17:00–18:00, with **14,670 pickups** across both days.

I kept Monday’s noon hour in the ranking because the trip counts were intact. I excluded it from the fee comparison because I had changed the fee values.

![Off-peak periods recorded higher total fees, while peak periods recorded more fees per hour on both dates.](./02_Peak_vs_Off_Peak.png)

| Day and period | Hours | Trips | Positive-fee share | Total fees | Fees per hour |
|---|---:|---:|---:|---:|---:|
| Monday · Peak | 6 | 36,659 | 72.63% | $19,968.75 | $3,328.13 |
| Monday · Off-peak | 10 | 44,624 | 71.92% | $24,069.00 | $2,406.90 |
| Saturday · Peak | 6 | 45,964 | 75.91% | $26,169.00 | $4,361.50 |
| Saturday · Off-peak | 11 | 59,665 | 74.66% | $33,408.00 | $3,037.09 |

Off-peak periods recorded more fees in total because they covered more hours. I divided each total by the number of hours in that period to compare equal units of time.

**Peak hours recorded 38.3% more fees per hour on Monday and 43.6% more on Saturday** than off-peak hours. The average fee per trip with a positive fee was $0.75 in all four groups. The difference came from the number of trips with a positive fee per hour.

### Daily totals and pickup zones

| Day | Valid trips | Trips with a positive fee | Recorded fees |
|---|---:|---:|---:|
| Monday | 86,867 | 58,717 | $44,037.75 |
| Saturday | 105,629 | 79,436 | $59,577.00 |

The daily totals include the simulated hour, with missing fees valued at zero. Monday’s total therefore understates the fees recorded in the original data.

I joined pickup location IDs to the taxi zone lookup and ranked the ten highest zones by recorded fees. **Midtown Center** led with $6,399.75, followed by Times Sq/Theatre District at $4,945.50 and Penn Station/Madison Sq West at $4,507.50.

**Scope.** These results cover two dates and exclude pickups before 07:00. I used trip counts to define peak demand. Measuring road congestion would require additional evidence, such as travel speeds. The outage was an experiment I introduced into the replay.

## How the pipeline works

| Component | What I implemented | Output |
|---|---|---|
| `producer.py` | I sorted trips by pickup time, simulated the missing fees and sent messages keyed by pickup zone. | Kafka topic `trips` with three partitions |
| `collect.py` | I read new messages and saved each batch before committing its Kafka offsets. | One raw Parquet file per nonempty batch |
| `process.py` | I applied quality checks in PySpark, saved the clean batch and recalculated results across all clean batches. | Half-hour windows, peak groups and zone rankings |
| `report.py` | I calculated shares and daily running totals, tested both alert rules and recorded each batch. | CSV reports and alert history |
| `kafka_to_kpis.py` | I scheduled collection, processing and reporting in order, with one active run and one retry per failed task. | An Airflow workflow scheduled every two minutes |

The two-minute schedule controls how often Airflow looks for new data. The 30-minute window controls which trips appear together in the report.

<details>
<summary>Quality rules and affected trip counts</summary>

| Rule | Condition | Trips | Action |
|---|---|---:|---|
| R2 | Drop-off at or before pickup | 1,974 | Remove |
| R3 | Duration over three hours | 81 | Remove |
| R4 | Negative fare or total | 9,816 | Remove |
| R5 | Distance at or below zero, or over 100 miles | 3,568 | Remove |
| F1 | Missing congestion fee | 4,037 | Flag, then fill with zero |
| F2 | Negative congestion fee | 3,222 | Remove |
| F3 | Positive fee other than $0.75 | 0 | Count and keep |

One trip can fail several rules. I calculated the number removed by subtracting retained trips from selected trips.

</details>

## What happens in Google Colab

Download `Faisal_Alkhelaiwi_NYC_Congestion_Fees.ipynb` and select **File → Upload notebook** in [Google Colab](https://colab.research.google.com/). The charts are already saved in the notebook. Choose how much of the project you want to run.

### 1. Explore the results

Leave both switches set to `False` and run the cells in order. The notebook recalculates the dashboard from embedded summaries without downloading the April dataset or starting any services.

| Section | What you will see |
|---|---|
| Overview | Selected trips, retained trips, half-hour windows and withheld fees |
| 1. Detecting a missing fee | A comparison of both days and a table with the four alerts and their thresholds |
| 2. Finding the busiest hours | A bar chart highlighting the six busiest pickup hours |
| 3. Comparing peak and off-peak fees | Total fees, fees per hour, positive-fee shares and the percentage difference |
| 4. Daily totals, pickup zones and quality | Cumulative fees, the top ten pickup zones and counts for each quality rule |

The message `Replay disabled` is expected in this mode. The opening dashboard always uses the embedded summaries. Section 6 checks the live replay separately.

### 2. Verify the results against the source data

Run the dashboard first. In Section 5, set `rebuild_from_source = True` and run the cell. It downloads the April Parquet file and zone lookup, repeats the analysis in pandas and saves the results in `nyc_source_check/`. This option needs internet access.

When the checks pass, the notebook prints the following messages.

```text
Verified 68 windows, four alerts and ten pickup zones.
Verified peak-hour rates and quality counts.
```

### 3. Replay the full pipeline

> **Use a fresh Colab runtime.** The setup resets the local Kafka topic and recreates the `raw`, `clean` and `kpis` folders under `/content/demo8`. Save any earlier demo outputs before starting.

1. Run through Section 5 to define the validation functions. You can leave `rebuild_from_source = False`.
2. Set `run_replay = True` at the start of Section 6. Run its cells once, in order. The notebook installs the tools, downloads the data and starts Kafka.
3. The producer sends one minute of trips, then waits half a second. The scheduled waits add up to about 17 minutes across both days. Setup, sending and processing take additional time.
4. Airflow starts processing batches. The first successful run can cover only part of the data. Section 6.4 waits for the reported trip count to match the producer’s expected count.
5. The notebook compares the replay with the reference results. Review the output, then run the final shutdown cell to pause the schedule and stop the services.

Under `/content/demo8/kpis/`, inspect `results.csv` for the window metrics, `alerts.csv` for each alert and its threshold, `peak.csv` for period totals, `top_zones.csv` for the zone ranking and `history.csv` for batch counts. The final validation cell writes `quality.csv`.

## What I learned

I now check whether the underlying values arrived before I interpret a drop in a financial metric. I also compare rates alongside totals whenever the periods have different lengths. Both decisions changed how I read this dashboard.

## Data and project context

I developed this project during the Principles of Big Data Analysis and Processing program at Tuwaiq Academy. I adapted the pipeline from the academy’s integration lab and used public data from the New York City Taxi and Limousine Commission.

- [NYC TLC trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [April 2025 yellow taxi trips · Parquet](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-04.parquet)
- [Taxi zone lookup · CSV](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv)
