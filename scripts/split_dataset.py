"""
Split data/curated_merged/train into train / validation / test, written to data/splits/
(git-ignored), each as Parquet + .json + .csv. How and why: docs/splits.md.

  validation, test   Autovit.ro rows only (the model is judged on the Romanian market)
  train              the remaining Autovit.ro rows + all AutoScout24 rows
                     (filter source == "Autovit.ro" for the Autovit-only model)

Rows are assigned by a hash of the car's specification, so the same car posted twice
(e.g. with different mileage) never ends up on both sides, and the split stays the same
when the scripts are re-run.

Usage (from the repo root, after merge_curated.py):
  python scripts/split_dataset.py
"""

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import curate_cars as base

AUTOVIT = "Autovit.ro"                 # value of `source` for Autovit rows
TRAIN_PCT, VALIDATION_PCT = 70, 15     # of Autovit rows; test gets the rest (15)
SEED = "iapsai-split-v1"               # change it to draw a different split
# The same car posted more than once: duplicate key without mileage (it can change between posts)
GROUP_COLUMNS = [c for c in base.SPEC_COLUMNS if c != "mileage_km"]
SPLITS = ["train", "validation", "test"]


def read_table(spark: SparkSession, path: Path) -> DataFrame:
    if not path.exists():
        raise SystemExit(f"{path} not found: run scripts/merge_curated.py first")
    return spark.read.parquet(str(path))


def assign_splits(train: DataFrame, clean: DataFrame) -> tuple[DataFrame, int]:
    """Adds `split`; returns the rows and how many AutoScout rows were dropped as copies of held-out cars."""
    info = clean.select("listing_id", "source", "country",
                        F.to_json(F.struct(*GROUP_COLUMNS)).alias("_group"))
    bucket = F.conv(F.substring(F.sha2(F.concat(F.lit(SEED), "_group"), 256), 1, 8), 16, 10).cast("long") % 100
    autovit = F.col("source") == AUTOVIT
    df = (train.join(info, "listing_id")
               .withColumn("split", F.when(~autovit | (bucket < TRAIN_PCT), "train")
                                     .when(bucket < TRAIN_PCT + VALIDATION_PCT, "validation")
                                     .otherwise("test")))
    # an AutoScout listing of a car that is in validation/test must not be trained on
    held_out = df.filter(F.col("split") != "train").select("_group").distinct()
    leaked = df.filter(~autovit).join(held_out, "_group", "left_semi").select("listing_id")
    n_leaked = leaked.count()
    return df.join(leaked, "listing_id", "left_anti").drop("_group"), n_leaked


def print_report(df: DataFrame, n_leaked: int) -> None:
    stats = {r["split"]: r for r in df.groupBy("split").agg(
        F.sum((F.col("source") == AUTOVIT).cast("int")).alias("autovit"),
        F.sum((F.col("source") != AUTOVIT).cast("int")).alias("autoscout"),
        F.percentile_approx(F.when(F.col("source") == AUTOVIT, F.col("price_euro")), 0.5).alias("median"),
        F.avg(F.when(F.col("source") == AUTOVIT, (F.col("fuel_type") == "electric").cast("int"))).alias("ev"),
        F.avg(F.when(F.col("source") == AUTOVIT, F.col("is_new").cast("int"))).alias("new"),
    ).collect()}
    autovit_n = sum(s["autovit"] for s in stats.values())
    print("\n================= SPLIT REPORT =================")
    print(f"{'':<12}{'Autovit':>9}{'(%)':>6}{'AutoScout':>11}{'total':>8}   Autovit only: {'median €':>9}{'electric':>9}{'new':>6}")
    for name in SPLITS:
        s = stats[name]
        print(f"{name:<12}{s['autovit']:>9}{100 * s['autovit'] / autovit_n:>6.1f}{s['autoscout']:>11}"
              f"{s['autovit'] + s['autoscout']:>8}   {'':<14}{s['median']:>9}{100 * s['ev']:>8.1f}%{100 * s['new']:>5.1f}%")
    print(f"\nAutoScout rows dropped (same car as a validation/test row): {n_leaked}")
    print("=================================================\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input", default=str(base.REPO_ROOT / "data" / "curated_merged"))
    parser.add_argument("--out", default=str(base.REPO_ROOT / "data" / "splits"))
    args = parser.parse_args()

    spark = (SparkSession.builder
             .appName("split-dataset")
             .master("local[*]")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    train = read_table(spark, Path(args.input) / "train")
    clean = read_table(spark, Path(args.input) / "listings_clean")
    df, n_leaked = assign_splits(train, clean)
    df = df.select("listing_id", "source", "country", *[c for c in train.columns if c != "listing_id"], "split").cache()

    out = Path(args.out)
    for name in SPLITS:
        table = df.filter(F.col("split") == name).drop("split")
        table.coalesce(1).write.mode("overwrite").parquet(str(out / name))
        base.write_readable_copies(table, str(out / name))

    print_report(df, n_leaked)
    print(f"written to {out}/:")
    print("  train/  validation/  test/            Parquet, for pandas / Spark")
    print("  train.json  validation.json  ...     open in an editor")
    print("  train.csv   validation.csv   ...     open in Excel / Numbers")
    spark.stop()


if __name__ == "__main__":
    main()
