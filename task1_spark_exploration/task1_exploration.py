# Task 1: load GSOD CSVs with PySpark, print schema, sample rows, counts, temperature checks.

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim

YEARS = ("2023", "2024", "2025")


def spark_session() -> SparkSession:
    s = (
        SparkSession.builder.appName("task1_gsod")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    return s


def csv_paths() -> list[str]:
    root = Path(__file__).resolve().parent / "data" / "gsod"
    out: list[str] = []
    for y in YEARS:
        d = root / y
        if d.is_dir():
            out.extend(str(p) for p in sorted(d.glob("*.csv")))
    return out


def load_df(spark: SparkSession):
    paths = csv_paths()
    if not paths:
        print("No CSV files found. Put CSVs in data/gsod/2023, 2024, 2025.")
        raise SystemExit(1)
    return spark.read.option("header", True).option("inferSchema", False).csv(paths)


def main() -> int:
    spark = spark_session()
    try:
        df = load_df(spark)

        # Schema is all strings because inferSchema=False
        print("\n Schema")
        df.printSchema()
        print("Types:", ", ".join(f"{n}={t}" for n, t in df.dtypes))

        print("\n First 5 rows")
        df.show(5, truncate=False)

        total = df.count()
        stations = df.select("STATION").distinct().count()
        years_n = df.select(F.substring(trim(col("DATE")), 1, 4).alias("y")).distinct().count()

        print("\n Counts")
        print(f"Total rows:     {total}")
        print(f"Unique stations: {stations}")
        print(f"Years in data:   {years_n}")

        # Turn TEMP / MAX / MIN into numbers, count the problems
        t = trim(col("TEMP")).cast("double")
        tmax = trim(col("MAX")).cast("double")
        tmin = trim(col("MIN")).cast("double")
        x = df.withColumn("temp_f", t).withColumn("max_f", tmax).withColumn("min_f", tmin)

        # Missing = could not parse to a number
        # Bad code = NOAA style missing (999.9, 9999.9, or anything >= 999)
        bad = col("temp_f").isin(999.9, 9999.9) | (col("temp_f") >= 999) # catches the usual codes
        weird = col("temp_f").isNotNull() & ~bad & ((col("temp_f") < -130) | (col("temp_f") > 150)) #numeric but not believable

        print("\n Temperature quality")
        print(f"TEMP missing (null after number cast): {x.filter(col('temp_f').isNull()).count()}")
        print(f"TEMP missing codes (999.9 / 9999.9 / >= 999): {x.filter(bad).count()}")
        print(f"TEMP outside plausible range (-130 to 150 F, excluding codes): {x.filter(weird).count()}")
        print(f"MAX missing: {x.filter(col('max_f').isNull()).count()}")
        print(f"MIN missing: {x.filter(col('min_f').isNull()).count()}")
        print(
            f"MAX missing codes: {x.filter(col('max_f').isin(999.9, 9999.9) | (col('max_f') >= 999)).count()}"
        )
        print(
            f"MIN missing codes: {x.filter(col('min_f').isin(999.9, 9999.9) | (col('min_f') >= 999)).count()}"
        )

        ok = (
            col("temp_f").isNotNull()
            & ~bad
            & (col("temp_f") >= -130)
            & (col("temp_f") <= 150)
        )
        n_ok = x.filter(ok).count()
        print(f"Rows with OK mean TEMP for later tasks: {n_ok}")

        print("\n Short summary")
        print(f"GSOD subset: 2023–2025, {stations} stations, {total} rows.")
        print("Columns load as strings; TEMP is numeric only in the checks above.")
        print(
            f"TEMP: {x.filter(col('temp_f').isNull()).count()} missing, "
            f"{x.filter(bad).count()} code-missing, {n_ok} rows usable."
        )

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
