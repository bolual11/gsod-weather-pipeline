# GSOD Weather Data Pipeline (Azure, PySpark, Hadoop)

Course project for DATA 479, Cloud Based Platforms for Data Science, University of Calgary (Winter 2026). This repo holds the parts I built: data staging in Azure, a PySpark exploration and data quality check, and a Hadoop MapReduce job.

## What it does

1. **Stage the data in Azure.** I picked 50 weather stations from NOAA's Global Surface Summary of the Day (GSOD) with a file for every year from 2023 to 2025, and uploaded them to an Azure Blob Storage container (`gsod-subset`), one folder per year.
2. **Explore and check quality with PySpark** (`task1_spark_exploration/`). Loads all 150 CSVs, prints the schema and row counts, then checks the temperature columns for missing values, NOAA missing codes (999.9 and 9999.9) and values outside a believable range (below -130 °F or above 150 °F).
3. **Average temperature with MapReduce** (`task3_mapreduce/`). A Python mapper and reducer for Hadoop Streaming that skip missing readings and compute the average temperature for each station and year. The output covers all 50 stations across 3 years.

## Files

| Folder | What's in it |
|---|---|
| `task1_spark_exploration/` | `task1_exploration.py`, and `stations_subset.txt` listing the 50 station IDs and why two were swapped out |
| `task3_mapreduce/` | `mapper.py`, `reducer.py` and the job output (`output.txt`) |
| `screenshots/` | The Azure storage account and blob container |

## Running it

**Data:** download the GSOD CSVs for the station IDs in `stations_subset.txt` from NOAA (https://www.ncei.noaa.gov/data/global-summary-of-the-day/access/) into `data/gsod/2023`, `data/gsod/2024` and `data/gsod/2025`. The raw data isn't in this repo.

**PySpark:**
```bash
pip install pyspark
python task1_spark_exploration/task1_exploration.py
```

**MapReduce (local test without Hadoop):**
```bash
cat data/gsod/*/*.csv | python task3_mapreduce/mapper.py | sort | python task3_mapreduce/reducer.py
```

**On Hadoop:**
```bash
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
  -files task3_mapreduce/mapper.py,task3_mapreduce/reducer.py \
  -mapper "python mapper.py" -reducer "python reducer.py" \
  -input /gsod -output /gsod_avg_temp
```

## Tools

Azure Blob Storage, PySpark, Hadoop Streaming, Python
