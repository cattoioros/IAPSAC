# Train / validation / test splits

`scripts/split_dataset.py` splits the model-ready table `data/curated_merged/train` (73,882 rows)
into three sets in `data/splits/`, each saved as Parquet, `.json` and `.csv`:

| split      | Autovit.ro | AutoScout24 | total  |
|------------|-----------:|------------:|-------:|
| train      | 20,221     | 45,229      | 65,450 |
| validation | 4,162      | 0           | 4,162  |
| test       | 4,270      | 0           | 4,270  |

The columns are the same as in `curated_merged/train`, plus `source` and `country` (needed to
tell the sites apart and as model inputs).

## How the split is made

1. **Validation and test come only from Autovit.ro.** The goal is predicting Romanian prices, and
   we compare a model trained on Autovit alone with one trained on Autovit + AutoScout24
   (see `data-proposal.md`, section 5). Both models must be scored on the same Romanian cars.
   Every AutoScout24 row goes into train.
2. **70 / 15 / 15 of the Autovit rows** go to train / validation / test.
3. **The same car stays in one split.** Deduplication in the curation scripts only removes
   *exact* copies. A car reposted with a slightly different mileage survives as a separate row
   (348 groups, 767 Autovit rows). If one copy were in train and another in test, the model would
   "remember" the price and the test error would look better than it really is. So rows are
   grouped by the duplicate key without mileage (make, model, version, year, first registration
   date, fuel, gearbox, body, engine size, power, colour, doors), and each group is assigned as a
   whole.
4. **Assignment by hash, not by random draw.** Each group gets a number from 0 to 99 from the
   SHA-256 of a fixed seed plus its key. Numbers 0–69 go to train, 70–84 to validation and 85–99 to
   test. The split is therefore reproducible, and when the scripts are re-run on a newer scrape,
   a car that was already in the data keeps its split. To draw a different split, change `SEED`
   in the script.
5. **No held-out car is trained on through the other site.** AutoScout24 rows with the same key as
   a validation/test car are dropped (none at the moment).

Because whole groups are assigned, the proportions are close to, but not exactly, 70/15/15
(70.6 / 14.5 / 14.9 %).

## Checks

- No `listing_id` and no car group appears in more than one split, and the three splits add up
  to the 73,882 rows of `curated_merged/train`.
- Re-running the script produces the same split.
- The Autovit rows look alike across the splits:

| split      | median price | electric | new cars |
|------------|-------------:|---------:|---------:|
| train      | 15,499 €     | 2.0 %    | 3.7 %    |
| validation | 15,750 €     | 2.4 %    | 4.3 %    |
| test       | 15,150 €     | 1.7 %    | 3.7 %    |

## How to use them

- **Model A (Autovit only):** train on `train` filtered to `source == "Autovit.ro"`.
- **Model B (Autovit + AutoScout24):** train on all of `train`, with `country` and `source` as inputs.
- Tune both on `validation`. Score them once, at the end, on `test` (MAE and MAPE in euros:
  the models predict `log_price`, so take `exp()` of the predictions first).
- Only 43 test cars are of a make with fewer than 20 Autovit training rows (33 of those makes are
  in AutoScout24). Results on rare makes alone will be noisy.

## How to run

After the curation and merge scripts (see `scripts/curated_merged_README.md`), from the `IAPSAC`
folder:

```
python scripts/split_dataset.py
```
