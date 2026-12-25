# What the paper does and what we have

This table decides when phase 1, building the paper, is finished: every row is done or marked out of scope.
Source: docs/reference/base-paper.pdf, read in full on 25 December 2026, figures and image tables included.

| # | In the paper | Where | We have | Task |
|---|---|---|---|---|
| 1 | CICDDoS2019 dataset | V-A | Done, both days, 70.4 million flows | T3 |
| 2 | Missing values, noise | V-B | Done | T3, T4 |
| 3 | Normalised features | V-B | Built, waiting for review: mean 0, deviation 1 | T17 |
| 4 | The 20 selected features | Table 3 | Built, waiting for review: exactly these 20 | T17 |
| 5 | XGBoost, Random Forest, Logistic Regression | Table 4 | Done with other features; with the paper's 20: built, waiting for review | T4, T7, T17 |
| 6 | SVM, K-Means, Naive Bayes | Table 4 | Built, waiting for review | T17 |
| 7 | Accuracy, precision, recall, specificity, F1, confusion matrices, bar charts | Table 4, Fig. 4, 5 | Built, waiting for review: docs/paper-comparison.md, docs/figures | T17 |
| 8 | Models tested on the live stream as well | V-E | Random Forest only | T20 |
| 9 | Each model with and without Kafka and Spark | VI-A | Missing | T20 |
| 10 | Shorter training time through Spark | V-D, VI-A | Missing | T20 |
| 11 | Kafka to Spark live pipeline | V-C, Fig. 3 | Done | T5 |
| 12 | Traffic sorted into normal, known attack, unknown attack | V-F | Missing | T21 |
| 13 | Risk low, medium, high, with a response for each | V-F, V-G | Missing | T21 |
| 14 | Mitigation: rate limiting, filtering, blocking | IV-A5 | Simulated block list only | T21 |
| 15 | Response time and time to mitigation | IV-A7, V-E | Scoring delay only | T21 |
| 16 | Hadoop storage between preprocessing and training | Fig. 3 only | Missing | T22 |
| 17 | z-score on the traffic rate | Eq. 4 | Done offline | T15 |
| 18 | Queue length, arrival rate and waiting time (Little's law) | Eq. 3 | Missing | T10 |
| 19 | High throughput, scaling | III, VI-A | Missing | T10 |
| 20 | Fault tolerance | III-A, VI-A | Done for the scorer | T14 |

Out of scope, because the paper describes them but runs no experiment on them: the differential equations of IV-A6,
user re-authentication, continuous training on the stream (a candidate for phase 2), several Kafka brokers.
