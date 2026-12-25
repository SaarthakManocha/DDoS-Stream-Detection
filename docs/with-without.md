# With and without Kafka and Spark (T20)

Written by `python src/comparison_tables.py`. Do not edit by hand. Reports: results/stream_vs_batch.json, results/training_times.json.
Trained on 01-12, tested on 03-11, the paper's 20 features. Values in percent unless stated.

## The same 20,000 flows, three ways

18,231 attack and 1,769 benign flows of 03-11 (seed 42). Errors are false alarms / missed attacks. "Without" is scikit-learn or XGBoost alone, trained on the same rows.

| Model | Without: accuracy | balanced | errors | Spark batch: accuracy | errors | Kafka + Spark: accuracy | errors | Predictions that differ, batch against stream | Kafka + Spark: balanced |
|---|---|---|---|---|---|---|---|---|---|
| Always attack | 91.16 | 50.00 | 1,769 / 0 | 91.16 | 1,769 / 0 | 91.16 | 1,769 / 0 |  | 50.00 |
| XGBoost | 99.43 | 97.03 | 104 / 10 | 99.56 | 75 / 13 | 99.56 | 75 / 13 | 0 | 97.84 |
| Random Forest | 99.56 | 97.71 | 80 / 9 | 99.49 | 68 / 34 | 99.49 | 68 / 34 | 0 | 97.98 |
| SVM (linear) | 99.54 | 98.88 | 34 / 58 | 99.64 | 14 / 58 | 99.64 | 14 / 58 | 0 | 99.45 |
| K-Means | 90.61 | 55.04 | 1,560 / 318 | 25.36 | 0 / 14,927 | 25.36 | 0 / 14,927 | 0 | 59.06 |
| Naive Bayes | 92.16 | 64.31 | 1,230 / 338 | 92.16 | 1,230 / 338 | 92.16 | 1,230 / 338 | 0 | 64.31 |
| Logistic Regression | 99.82 | 99.52 | 15 / 21 | 99.82 | 14 / 22 | 99.82 | 14 / 22 | 0 | 99.54 |

## Delay through Kafka and Spark, in seconds

From sending a flow to having its prediction, at 200 flows a second, one run per model.

| Model | Median | 95th percentile | Largest |
|---|---|---|---|
| XGBoost | 0.78 | 1.25 | 3.45 |
| Random Forest | 0.74 | 1.20 | 1.88 |
| SVM (linear) | 0.68 | 1.13 | 1.63 |
| K-Means | 0.69 | 1.14 | 1.88 |
| Naive Bayes | 0.68 | 1.13 | 1.69 |
| Logistic Regression | 0.68 | 1.13 | 1.64 |

## Reported by the paper, not directly comparable

Accuracy as its section VI-A gives it. The paper does not describe how the two sides were compared. Ours: the table above.

| Model | Paper: without | Paper: with | Difference | Ours: without | Ours: with |
|---|---|---|---|---|---|
| XGBoost | 92 | 95 | +3 | 99.43 | 99.56 |
| Random Forest | 89 | 94 | +5 | 99.56 | 99.49 |
| SVM (linear) | 92 | 93 | +1 | 99.54 | 99.64 |
| K-Means | 78 | 85 | +7 | 90.61 | 25.36 |
| Naive Bayes | not given | not given | - | 92.16 | 92.16 |
| Logistic Regression | not given | not given | - | 99.82 | 99.82 |

## Training time in seconds

Median of the runs, then every run in brackets. Reading and warm-up are not included. "Times faster" is Spark's median divided by the other: above 1 the version without Spark is faster.

### 10% of the training rows (115,695)

| Model | Spark | Without Spark | Times faster without |
|---|---|---|---|
| XGBoost | 4.88 (4.54, 5.56, 4.88) | 1.00 (1.00, 0.34, 10.05) | 4.9 |
| Random Forest | 6.81 (6.81, 6.30, 7.44) | 1.44 (1.44, 1.00, 1.44) | 4.7 |
| SVM (linear) | 11.61 (11.78, 11.17, 11.61) | 2.11 (2.42, 2.03, 2.11) | 5.5 |
| K-Means | 1.46 (1.51, 1.30, 1.46) | 0.17 (0.24, 0.17, 0.17) | 8.4 |
| Naive Bayes | 0.40 (0.40, 0.33, 0.47) | 0.05 (0.05, 0.04, 0.05) | 7.8 |
| Logistic Regression | 4.84 (5.09, 4.84, 4.68) | 0.96 (1.95, 0.96, 0.55) | 5.0 |
| XGBoost, 1 thread (T17's setting) | 5.17 (5.42, 5.07, 5.17) | (as above) | - |

### 50% of the training rows (578,477)

| Model | Spark | Without Spark | Times faster without |
|---|---|---|---|
| XGBoost | 8.32 (9.06, 7.07, 8.32) | 3.50 (3.55, 1.49, 3.50) | 2.4 |
| Random Forest | 24.99 (28.63, 24.82, 24.99) | 8.63 (9.71, 8.33, 8.63) | 2.9 |
| SVM (linear) | 11.93 (12.45, 11.60, 11.93) | 15.54 (15.78, 15.54, 14.64) | 0.8 |
| K-Means | 2.71 (2.71, 2.70, 2.74) | 0.32 (0.32, 0.32, 0.29) | 8.5 |
| Naive Bayes | 0.58 (0.58, 0.55, 0.62) | 0.21 (0.21, 0.21, 0.24) | 2.7 |
| Logistic Regression | 6.65 (7.06, 6.65, 6.39) | 2.92 (2.92, 2.88, 3.50) | 2.3 |
| XGBoost, 1 thread (T17's setting) | 10.65 (10.65, 10.34, 10.66) | (as above) | - |

### 100% of the training rows (1,156,953)

| Model | Spark | Without Spark | Times faster without |
|---|---|---|---|
| XGBoost | 11.74 (14.43, 11.74, 11.11) | 3.68 (4.08, 3.20, 3.68) | 3.2 |
| Random Forest | 45.66 (62.52, 44.85, 45.66) | 16.37 (16.37, 15.79, 16.50) | 2.8 |
| SVM (linear) | 16.62 (17.88, 16.62, 16.04) | 38.91 (38.91, 38.92, 36.81) | 0.4 |
| K-Means | 5.59 (5.68, 4.85, 5.59) | 0.59 (0.59, 0.69, 0.55) | 9.5 |
| Naive Bayes | 0.77 (0.77, 0.64, 0.83) | 0.50 (0.50, 0.47, 0.51) | 1.5 |
| Logistic Regression | 8.96 (8.96, 9.89, 8.63) | 6.34 (7.02, 5.81, 6.34) | 1.4 |
| XGBoost, 1 thread (T17's setting) | 17.39 (19.57, 16.91, 17.39) | (as above) | - |

### Reading time in seconds

From Parquet files to rows ready for training.

| Training rows | Spark | Without Spark |
|---|---|---|
| 10% | 0.48 (0.43 to 0.54, 3 readings) | 0.06 (0.04 to 0.15, 15 readings) |
| 50% | 1.45 (1.24 to 1.46, 3 readings) | 0.10 (0.09 to 0.18, 17 readings) |
| 100% | 2.60 (1.85 to 4.30, 3 readings) | 0.20 (0.16 to 0.33, 18 readings) |

### Spark's warm-up fits, not counted above

The first fit of each model in a session, on 10% of the rows, one per round.

| Model | Seconds |
|---|---|
| XGBoost | 8.77, 7.75, 8.17 |
| Random Forest | 10.66, 7.68, 9.77 |
| SVM (linear) | 15.19, 12.95, 14.00 |
| K-Means | 3.33, 2.23, 3.10 |
| Naive Bayes | 1.08, 0.87, 0.85 |
| Logistic Regression | 7.52, 5.82, 6.09 |
| XGBoost, 1 thread (T17's setting) | 8.87, 8.05, 8.42 |

## Errors on all of 03-11, by share of training rows

False alarms (of 56,965) / missed attacks (of 600,909). A range means that the runs differ although the seed is the same.

### Spark

| Model | 10%: errors | accuracy | balanced | 50%: errors | accuracy | balanced | 100%: errors | accuracy | balanced |
|---|---|---|---|---|---|---|---|---|---|
| XGBoost | 2,019 / 1,288 | 99.50 | 98.12 | 2,254 / 358 | 99.60 | 97.99 | 2,559 / 381 | 99.55 | 97.72 |
| Random Forest | 2,739 / 686 | 99.48 | 97.54 | 2,131 / 833 | 99.55 | 98.06 | 2,045 / 871 | 99.56 | 98.13 |
| SVM (linear) | 864 / 551 | 99.78 | 99.20 | 508 / 1,612 | 99.68 | 99.42 | 498 / 1,256 | 99.73 | 99.46 |
| K-Means | 32 / 491,150 | 25.34 | 59.10 | 33 / 491,185 | 25.33 | 59.10 | 33 / 491,189 | 25.33 | 59.10 |
| Naive Bayes | 18,392 / 15,591 | 94.83 | 82.56 | 40,148 / 11,330 | 92.18 | 63.82 | 39,875 / 11,308 | 92.22 | 64.06 |
| Logistic Regression | 537 / 686 | 99.81 | 99.47 | 484 / 643 | 99.83 | 99.52 | 499 to 501 / 780 to 789 | 99.81 | 99.50 |
| XGBoost, 1 thread (T17's setting) | 2,019 / 1,288 | 99.50 | 98.12 | 2,254 / 358 | 99.60 | 97.99 | 2,559 / 381 | 99.55 | 97.72 |

### Without Spark

| Model | 10%: errors | accuracy | balanced | 50%: errors | accuracy | balanced | 100%: errors | accuracy | balanced |
|---|---|---|---|---|---|---|---|---|---|
| XGBoost | 1,947 / 1,273 | 99.51 | 98.19 | 1,797 / 293 | 99.68 | 98.40 | 3,385 / 272 | 99.44 | 97.01 |
| Random Forest | 2,779 / 322 | 99.53 | 97.53 | 2,300 / 339 | 99.60 | 97.95 | 2,477 / 401 | 99.56 | 97.79 |
| SVM (linear) | 934 / 2,184 | 99.53 | 99.00 | 912 / 2,752 | 99.44 | 98.97 | 1,022 / 1,498 | 99.62 | 98.98 |
| K-Means | 32 / 491,150 | 25.34 | 59.10 | 33 / 491,184 | 25.33 | 59.10 | 50,375 / 10,674 | 90.72 | 54.90 |
| Naive Bayes | 18,392 / 15,591 | 94.83 | 82.56 | 40,148 / 11,330 | 92.18 | 63.82 | 39,875 / 11,308 | 92.22 | 64.06 |
| Logistic Regression | 532 / 524 | 99.84 | 99.49 | 494 / 684 | 99.82 | 99.51 | 502 / 726 | 99.81 | 99.50 |

## K-Means depends on its random start (diagnosis made after the scores were seen)

All training rows, ten seeds on each side, all of 03-11. Cost is what K-Means tries to make small.

| Cost | False alarms / missed attacks | Accuracy | Balanced | Seeds with Spark | Seeds without Spark |
|---|---|---|---|---|---|
| 15,649,217 | 50,375 / 10,674 to 10,675 | 90.72 | 54.90 | 43, 45, 46, 47, 49, 51 | 42, 44, 47, 48, 50 |
| 18,022,249 | 33 / 491,188 to 491,190 | 25.33 | 59.10 | 42, 44, 48 | 43, 45, 46, 49, 51 |
| 21,870,681 | 56,933 / 6 | 91.34 | 50.03 | 50 | none |

## Steps and warnings

| Model | Share | Spark: steps | Without: steps | Warnings without Spark |
|---|---|---|---|---|
| SVM (linear) | 10% | 100 | 100 | Liblinear failed to converge, increase the number of iterations. |
| SVM (linear) | 50% | 100 | 100 | Liblinear failed to converge, increase the number of iterations. |
| SVM (linear) | 100% | 100 | 100 | Liblinear failed to converge, increase the number of iterations. |
| K-Means | 10% | 4 | 8 | none |
| K-Means | 50% | 4 | 4 | none |
| K-Means | 100% | 5 | 4 | none |
| Logistic Regression | 10% | 100 | 100 | lbfgs failed to converge (status=1): |
| Logistic Regression | 50% | 100 | 100 | lbfgs failed to converge (status=1): |
| Logistic Regression | 100% | 100 | 100 | lbfgs failed to converge (status=1): |

## Known differences between the two sides

- **XGBoost:** Same library and settings. Spark hands the rows to a Python process first; that is part of its training time.
- **Random Forest:** scikit-learn tries every split point, Spark at most 32 per feature. Different random numbers.
- **SVM (linear):** Another method: scikit-learn goes through the rows one by one, on one thread; Spark uses all rows per step. 100 steps at most in both, but a step is not the same work. Spark has no penalty on large weights; scikit-learn needs one (C = 1, very weak with this many rows) and applies it to the intercept too.
- **K-Means:** Other way of choosing the two starting points (k-means++ against k-means||), other meaning of the stop limit.
- **Naive Bayes:** Same method. scikit-learn uses one thread.
- **Logistic Regression:** Same method (L-BFGS), no penalty, 100 steps at most in both. The stop limit has another meaning. scikit-learn is threaded only inside its matrix products.
