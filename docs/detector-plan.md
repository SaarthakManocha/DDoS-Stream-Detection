# Plan for the two-stage detector

Written on 30 December 2026, before any detector was run on the two new networks. Changes after that go in the section
"Changes" at the end, with date and reason. Nothing above it is edited.

## Question
Counting flows per target works on day 20-02 but misses the flood of few, heavy flows, and it was tested on one day only.
Can one detector catch both kinds of flood, and does it still work on networks that played no part in its design?

## Roles of the data
| Data | Role |
|---|---|
| 20-02 (CSE-CIC-IDS2018) | Development. The detector may be designed and set on it. Its results are called "development day", never proof |
| CIC-IDS2017: Monday | Normal level of the third network. No attacks |
| CIC-IDS2017: Wednesday, and Friday afternoon (DDoS file) | Test. Not touched before the detector is frozen |
| Bogazici University (BOUN), TCP file and UDP file | Test, fourth network. Not touched before the detector is frozen |

Already seen when this was written: columns, number of rows, labels, and first and last time per label of the CIC-IDS2017 files; columns,
first and last rows of the BOUN files. Not seen: any count per target or window, any score.

## What the files allow
- **CIC-IDS2017.** Wednesday and Friday carry times to the minute only, Monday to the second. So this network is tested with
  60-second windows, Monday included. The clock has 12 hours without AM/PM: hours 1 to 7 are afternoon. A flow is dated by its start.
  All attacks reach the web server 192.168.10.50 through one address (172.16.0.1, address translation), so the number of sources
  cannot help there. Heartbleed (11 flows) is not a flood: leave it out of the attack windows and say so.
- **BOUN** holds packets, not flows, and has no label. Published description (Erhan and Anarim, Data in Brief 32, 106187, 2020): victim 10.50.199.86, 80 s of waiting and then 20 s of
  attack, repeated, with 1,000, 1,500, 2,000 and 2,500 packets a second, random source addresses. A "flow" is one distinct set of
  addresses, ports and protocol inside a window. UDP packets have no ports in the file. Windows of 10 s. The normal level comes from the first 80 s,
  which is only 8 windows: the level per target is weak there, and the report says so. The two files are separate recordings with their own normal level.
- **20-02** as before: flows dated by their end (way B), 10-second windows. All of it again with 60-second windows, to see what the longer window costs.

## Stage 1: which target is under attack
For every destination address a and window w, three signals: flows F, forward packets P, distinct source addresses S.
For each signal x, a relative level:

    r_x(a, w) = log2( (x + c_x) / (b_x(a) + c_x) )

- b_x(a): the 99th percentile of x at address a over all calm windows, empty windows counted as 0. Unknown address: 0.
- c_x: the 99.9th percentile of all non-empty values of x in the calm period of that network.

It reads as "how many doublings above normal". A quiet address needs far more than c_x to stand out, a busy one a multiple of its own level.
- **Limit per signal:** t_x = m_x + d_x. m_x is the largest r_x in the last third of the calm period, with b and c learned on the first two
  thirds. d_x is a fixed margin in doublings, the same on every network. BOUN is too short to split: learn on windows 1 to 5, take m_x from windows 6 to 8.
  After m_x is set, b and c are learned again on the whole calm period.
- **Alert** for (a, w) if at least one used signal is above its limit in k windows in a row.
- **Set on 20-02 only, from this list and nothing else:** signals {F, P}, {F, P, S}, {P}, {F}; d_x in {0, 1, 2, 3}, one value for all signals; k in {1, 2}. That is 32 settings.
- **Choice:** among the settings that catch at least 95% of the windows of both floods, the one with the fewest false alarms. Tie: smaller k, then
  fewer signals, then larger d. If none reaches 95% for both, the one with the highest smaller share. Publish all 32 rows.

## Stage 2: which sources cause it
For an alerted (a, w), take the signal with the largest excess over its limit (F or P). Sort the sources by that signal. Mark sources from the top until
the rest of the traffic is at or below b_x(a) + c_x. A flow is called attack if its target is alerted in its window and its source is marked.
If more than 1,000 sources would have to be marked, mark none and report "many sources, protect the target": blocking single addresses is useless
against random ones. No setting to tune. All responses stay simulated.

## Rivals, same data, same calm period
1. Counting flows per target (T15's rule) and counting packets (T18's rule), unchanged.
2. Entropy of destination addresses per window, normalised, with a moving average as limit that is frozen during an alarm. It names no target: judge it by window only.
3. Isolation Forest and a small autoencoder (one hidden layer) on log(1 + x) and r_x of the three signals, trained on the calm period of the same network, seeds 42 to 46.
   Their cut-off is the largest score in the last third of the calm period.
4. XGBoost, Random Forest and Logistic Regression with the 20 features, trained on 01-12, unchanged, on 20-02 and CIC-IDS2017. BOUN has no such features.
Rivals 2 and 3 use library defaults or the values of the source, written down before the first test run.

## Report, per network and per attack
- Share of attack windows caught, false alarms (target and window) in total and per hour, time from the first attack flow to the end of the first alerted window.
- Per flow (20-02, CIC-IDS2017): missed attacks, false alarms, balanced accuracy, and how many normal flows to the victim were flagged.
- An attack window is one in which attack flows (BOUN: attack packets) go to the victim. An alert for the victim in such a window is right, any other alert is false.
- 95% ranges by drawing blocks of 5 minutes again (BOUN: too short, give the plain counts instead).
- Parts: each signal alone, without stage 2, without b (network limit only), without c. On all networks, after the main result, marked as explanation.

## Verdicts, fixed now
- **Works on a new network:** at least 90% of the attack windows of the floods caught and no more false alarms per hour than counting flows. One answer for each network. Floods: DoS Hulk, DoS GoldenEye and DDoS on
  CIC-IDS2017, both on BOUN. Slowloris and Slowhttptest are slow attacks, not floods: report them, they do not decide.
- **Better than counting flows:** catches more attack windows on at least one network, no fewer on any, and no more false alarms on any.
- **Better than the learned rivals:** the same comparison with the better of Isolation Forest and autoencoder.
- If a verdict is no, it stays no. The detector is not changed after the first test run.

## Order
1. Prepare the readers for the new files. On the test files check only columns, times and unreadable rows.
2. Build and set the detector on 20-02. Unit tests with made-up rows. Commit.
3. Set the tag `detector-frozen` and push it. Rivals are written and committed before this tag too.
4. Run everything once on the test data. Report, whatever comes out.
5. After the review: parts, live version on Kafka and Spark.

## Changes
None.
