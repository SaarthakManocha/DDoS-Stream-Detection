# The paper's experiment on our data (T17)

Written by `python src/paper_figures.py` from docs/results/paper_models.json. Do not edit by hand.
Run: `python src/paper_models.py`, 2026-12-25, seed 42. All values in percent except the counts. Attack is the positive class.
Attacks were downsampled, so accuracy, precision and F1 depend on the sample. Compare accuracy with "Always attack".

## Reported by the paper, other data sample, not directly comparable

Table 4 as printed. Its percentages do not follow from its own counts (docs/paper-notes.md).

| Model | TP | FN | FP | TN | Accuracy | Precision | Recall | Specificity | F1 |
|---|---|---|---|---|---|---|---|---|---|
| XGBoost | 120 | 10 | 5 | 135 | 95.2 | 89.0 | 95.2 | 96.0 | 88.7 |
| Random Forest | 118 | 12 | 6 | 134 | 93.2 | 89.4 | 91.2 | 95.3 | 87.1 |
| SVM | 119 | 11 | 7 | 133 | 91.2 | 91.0 | 91.0 | 95.0 | 85.0 |
| K-Means | 105 | 25 | 15 | 125 | 84.6 | 88.0 | 81.6 | 89.4 | 80.1 |
| Naive Bayes | 95 | 35 | 20 | 120 | 76.9 | 76.0 | 73.1 | 85.2 | 67.9 |
| Logistic Regression | 110 | 20 | 18 | 122 | 74.1 | 75.0 | 84.6 | 87.1 | 70.4 |

## Same day (01-12, last 30%), with Destination Port (the paper's setup)

Trained on 770,060 attack and 39,804 benign flows, 20 features.

| Model | TP | FN | FP | TN | Accuracy | Balanced accuracy | Precision | Recall | Specificity | F1 | False positive rate | False negative rate |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Always attack | 330,030 | 0 | 17,059 | 0 | 95.09 | 50.00 | 95.09 | 100.00 | 0.00 | 97.48 | 100.00 | 0.00 |
| XGBoost | 329,750 | 280 | 614 | 16,445 | 99.74 | 98.16 | 99.81 | 99.92 | 96.40 | 99.86 | 3.60 | 0.08 |
| Random Forest | 329,522 | 508 | 135 | 16,924 | 99.81 | 99.53 | 99.96 | 99.85 | 99.21 | 99.90 | 0.79 | 0.15 |
| SVM | 328,748 | 1,282 | 166 | 16,893 | 99.58 | 99.32 | 99.95 | 99.61 | 99.03 | 99.78 | 0.97 | 0.39 |
| K-Means | 329,833 | 197 | 15,189 | 1,870 | 95.57 | 55.45 | 95.60 | 99.94 | 10.96 | 97.72 | 89.04 | 0.06 |
| Naive Bayes | 325,737 | 4,293 | 5,122 | 11,937 | 97.29 | 84.34 | 98.45 | 98.70 | 69.97 | 98.58 | 30.03 | 1.30 |
| Logistic Regression | 327,948 | 2,082 | 162 | 16,897 | 99.35 | 99.21 | 99.95 | 99.37 | 99.05 | 99.66 | 0.95 | 0.63 |

Recall by attack type:

| Attack type | XGBoost | Random Forest | SVM | K-Means | Naive Bayes | Logistic Regression |
|---|---|---|---|---|---|---|
| dns | 99.96 | 99.97 | 98.50 | 100.00 | 99.98 | 98.46 |
| ldap | 100.00 | 99.99 | 99.99 | 100.00 | 99.99 | 99.99 |
| mssql | 100.00 | 100.00 | 100.00 | 99.99 | 100.00 | 100.00 |
| netbios | 100.00 | 100.00 | 99.99 | 99.91 | 99.90 | 99.99 |
| ntp | 99.97 | 99.92 | 97.98 | 100.00 | 89.74 | 98.43 |
| snmp | 99.99 | 99.99 | 99.96 | 100.00 | 99.99 | 99.96 |
| ssdp | 99.99 | 99.99 | 99.99 | 100.00 | 99.99 | 99.99 |
| syn | 99.63 | 99.40 | 99.91 | 99.92 | 98.49 | 98.37 |
| tftp | 99.98 | 99.95 | 99.87 | 99.99 | 99.92 | 99.87 |
| udp | 100.00 | 99.99 | 99.99 | 100.00 | 100.00 | 99.99 |
| udplag | 99.60 | 99.33 | 100.00 | 99.55 | 98.05 | 98.46 |
| webddos | 88.64 | 46.21 | 0.76 | 96.97 | 33.33 | 0.00 |

## Unseen day (train 01-12, test 03-11), with Destination Port (the paper's setup)

Trained on 1,100,090 attack and 56,863 benign flows, 20 features.

| Model | TP | FN | FP | TN | Accuracy | Balanced accuracy | Precision | Recall | Specificity | F1 | False positive rate | False negative rate |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Always attack | 600,909 | 0 | 56,965 | 0 | 91.34 | 50.00 | 91.34 | 100.00 | 0.00 | 95.47 | 100.00 | 0.00 |
| XGBoost | 600,558 | 351 | 2,627 | 54,338 | 99.55 | 97.66 | 99.56 | 99.94 | 95.39 | 99.75 | 4.61 | 0.06 |
| Random Forest | 599,750 | 1,159 | 2,003 | 54,962 | 99.52 | 98.15 | 99.67 | 99.81 | 96.48 | 99.74 | 3.52 | 0.19 |
| SVM | 599,020 | 1,889 | 496 | 56,469 | 99.64 | 99.41 | 99.92 | 99.69 | 99.13 | 99.80 | 0.87 | 0.31 |
| K-Means | 109,720 | 491,189 | 33 | 56,932 | 25.33 | 59.10 | 99.97 | 18.26 | 99.94 | 30.88 | 0.06 | 81.74 |
| Naive Bayes | 589,601 | 11,308 | 39,875 | 17,090 | 92.22 | 64.06 | 93.67 | 98.12 | 30.00 | 95.84 | 70.00 | 1.88 |
| Logistic Regression | 600,113 | 796 | 500 | 56,465 | 99.80 | 99.49 | 99.92 | 99.87 | 99.12 | 99.89 | 0.88 | 0.13 |

Recall by attack type:

| Attack type | XGBoost | Random Forest | SVM | K-Means | Naive Bayes | Logistic Regression |
|---|---|---|---|---|---|---|
| ldap | 100.00 | 99.99 | 99.98 | 99.82 | 100.00 | 99.98 |
| mssql | 100.00 | 99.98 | 99.98 | 10.01 | 99.99 | 99.98 |
| netbios | 99.99 | 99.99 | 99.98 | 0.00 | 99.89 | 99.98 |
| portmap | 99.97 | 99.86 | 99.86 | 0.06 | 99.96 | 99.88 |
| syn | 99.72 | 99.13 | 98.43 | 0.00 | 88.91 | 99.49 |
| udp | 100.00 | 100.00 | 100.00 | 0.00 | 100.00 | 100.00 |
| udplag | 98.77 | 93.97 | 93.91 | 0.00 | 97.76 | 94.34 |

## Same day (01-12, last 30%), without Destination Port

Trained on 770,060 attack and 39,804 benign flows, 19 features.

| Model | TP | FN | FP | TN | Accuracy | Balanced accuracy | Precision | Recall | Specificity | F1 | False positive rate | False negative rate |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Always attack | 330,030 | 0 | 17,059 | 0 | 95.09 | 50.00 | 95.09 | 100.00 | 0.00 | 97.48 | 100.00 | 0.00 |
| XGBoost | 329,659 | 371 | 4 | 17,055 | 99.89 | 99.93 | 100.00 | 99.89 | 99.98 | 99.94 | 0.02 | 0.11 |
| Random Forest | 329,286 | 744 | 2 | 17,057 | 99.79 | 99.88 | 100.00 | 99.77 | 99.99 | 99.89 | 0.01 | 0.23 |
| SVM | 328,243 | 1,787 | 474 | 16,585 | 99.35 | 98.34 | 99.86 | 99.46 | 97.22 | 99.66 | 2.78 | 0.54 |
| K-Means | 329,833 | 197 | 15,189 | 1,870 | 95.57 | 55.45 | 95.60 | 99.94 | 10.96 | 97.72 | 89.04 | 0.06 |
| Naive Bayes | 326,285 | 3,745 | 11,473 | 5,586 | 95.62 | 65.81 | 96.60 | 98.87 | 32.75 | 97.72 | 67.25 | 1.13 |
| Logistic Regression | 328,760 | 1,270 | 451 | 16,608 | 99.50 | 98.49 | 99.86 | 99.62 | 97.36 | 99.74 | 2.64 | 0.38 |

Recall by attack type:

| Attack type | XGBoost | Random Forest | SVM | K-Means | Naive Bayes | Logistic Regression |
|---|---|---|---|---|---|---|
| dns | 99.82 | 99.93 | 98.43 | 100.00 | 99.99 | 98.45 |
| ldap | 99.99 | 99.99 | 99.99 | 100.00 | 99.99 | 99.99 |
| mssql | 100.00 | 100.00 | 100.00 | 99.99 | 100.00 | 100.00 |
| netbios | 99.99 | 99.99 | 99.99 | 99.91 | 99.91 | 99.99 |
| ntp | 99.89 | 99.87 | 96.35 | 100.00 | 89.50 | 98.07 |
| snmp | 99.98 | 99.97 | 99.96 | 100.00 | 100.00 | 99.96 |
| ssdp | 99.99 | 99.99 | 99.99 | 100.00 | 100.00 | 99.99 |
| syn | 99.68 | 99.18 | 99.91 | 99.92 | 99.40 | 99.91 |
| tftp | 99.95 | 99.89 | 99.88 | 99.99 | 99.97 | 99.88 |
| udp | 99.99 | 99.99 | 99.99 | 100.00 | 100.00 | 99.99 |
| udplag | 99.63 | 99.09 | 100.00 | 99.55 | 98.98 | 99.99 |
| webddos | 63.64 | 12.88 | 6.06 | 96.97 | 67.42 | 0.76 |

## Unseen day (train 01-12, test 03-11), without Destination Port

Trained on 1,100,090 attack and 56,863 benign flows, 19 features.

| Model | TP | FN | FP | TN | Accuracy | Balanced accuracy | Precision | Recall | Specificity | F1 | False positive rate | False negative rate |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Always attack | 600,909 | 0 | 56,965 | 0 | 91.34 | 50.00 | 91.34 | 100.00 | 0.00 | 95.47 | 100.00 | 0.00 |
| XGBoost | 600,179 | 730 | 554 | 56,411 | 99.80 | 99.45 | 99.91 | 99.88 | 99.03 | 99.89 | 0.97 | 0.12 |
| Random Forest | 599,382 | 1,527 | 3,729 | 53,236 | 99.20 | 96.60 | 99.38 | 99.75 | 93.45 | 99.56 | 6.55 | 0.25 |
| SVM | 599,252 | 1,657 | 1,455 | 55,510 | 99.53 | 98.59 | 99.76 | 99.72 | 97.45 | 99.74 | 2.55 | 0.28 |
| K-Means | 109,707 | 491,202 | 32 | 56,933 | 25.33 | 59.10 | 99.97 | 18.26 | 99.94 | 30.88 | 0.06 | 81.74 |
| Naive Bayes | 589,571 | 11,338 | 41,083 | 15,882 | 92.03 | 63.00 | 93.49 | 98.11 | 27.88 | 95.74 | 72.12 | 1.89 |
| Logistic Regression | 599,871 | 1,038 | 1,270 | 55,695 | 99.65 | 98.80 | 99.79 | 99.83 | 97.77 | 99.81 | 2.23 | 0.17 |

Recall by attack type:

| Attack type | XGBoost | Random Forest | SVM | K-Means | Naive Bayes | Logistic Regression |
|---|---|---|---|---|---|---|
| ldap | 99.99 | 99.99 | 99.98 | 99.82 | 100.00 | 99.98 |
| mssql | 99.99 | 99.98 | 99.98 | 10.00 | 99.99 | 99.98 |
| netbios | 99.99 | 99.99 | 99.99 | 0.00 | 99.89 | 99.99 |
| portmap | 99.92 | 99.84 | 99.89 | 0.05 | 99.96 | 99.89 |
| syn | 99.44 | 98.81 | 98.59 | 0.00 | 88.88 | 99.22 |
| udp | 100.00 | 100.00 | 100.00 | 0.00 | 100.00 | 100.00 |
| udplag | 96.69 | 92.31 | 94.61 | 0.00 | 97.76 | 94.61 |

## The two K-Means clusters in the training rows

Each is named after the class with the larger class-weighted share.

| Run | Cluster | Benign rows | Attack rows | Weighted attack share | Name |
|---|---|---|---|---|---|
| same_day | 0 | 37,040 | 745,616 | 50.99 | attack |
| same_day | 1 | 2,764 | 24,444 | 31.37 | benign |
| unseen_day | 0 | 56,835 | 797,497 | 42.04 | benign |
| unseen_day | 1 | 28 | 302,593 | 99.82 | attack |
| same_day_no_port | 0 | 37,041 | 745,616 | 50.99 | attack |
| same_day_no_port | 1 | 2,763 | 24,444 | 31.38 | benign |
| unseen_day_no_port | 0 | 28 | 302,530 | 99.82 | attack |
| unseen_day_no_port | 1 | 56,835 | 797,560 | 42.04 | benign |
