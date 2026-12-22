# Problems found in the base paper

Recomputed from the confusion-matrix counts in its Table 4.

| Model | Metric | Reported | From its counts |
|---|---|---|---|
| XGBoost | Accuracy | 95.2 | 94.4 |
| XGBoost | Precision | 89.0 | 96.0 |
| XGBoost | F1 | 88.7 | 94.1 |
| Logistic Regression | Accuracy | 74.1 | 85.9 |

- Figure 4 and Table 4 swap false positives and false negatives.
- Each confusion matrix holds 270 samples.
- No train/test split, hyperparameters, cluster setup, latency or throughput given.
- The claimed accuracy gain from Kafka has no described controlled comparison.
- Mitigation is described but not evaluated.

## What the paper proposes
Network flows -> Kafka -> Spark preprocessing -> MLlib classifier -> alert -> prevention.
Models: XGBoost, Random Forest, SVM, K-Means, Naive Bayes, Logistic Regression.
Table 3 lists 20 features (duration, byte and packet rates, packet length and
inter-arrival statistics, destination port, ACK flag count). The text also mentions
Protocol and others that the table omits. Source: docs/reference/base-paper.pdf.
