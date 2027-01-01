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
Nothing above is changed. On 30 December 2026, before the tag `detector-frozen`, these points were settled that the plan leaves open.
Points 1 to 10 were in the code before the 32 settings were computed. The script is src/two_stage.py.

1. **Percentiles** use linear interpolation. For b_x(a) all calm windows count, those without traffic as 0.
2. **Thirds:** the first two thirds are rounded down to whole windows (423 of 635 on 20-02; 5 of 8 on BOUN).
3. **k windows in a row:** the same signal in neighbouring windows of one address. Only the last of them is an alert, earlier ones are not marked afterwards.
4. **Choice:** made on 20-02 with 10-second windows. That one setting is used on every network, also with 60-second windows. The 32 rows with 60 seconds are information.
   A tie that is left after the plan's rule goes to the set listed first. If no setting reached 95%, ties would be settled by false alarms, then the same rule.
5. **Stage 2:** if only S gives the alert, the larger excess of F and P is taken all the same. Sources with equal traffic are taken in the order of their address.
   An alert can need no source at all, if the target's traffic is at or below b + c.
6. **Attack windows** are windows of the victim only: 172.31.69.25, 192.168.10.50, 10.50.199.86. Attack flows to another address make no attack window, and an alert there is false.
   So is an alert in the Heartbleed windows. Heartbleed flows stay in the traffic, but no answer about them is judged. On 20-02 the UDP flood is protocol 17.
7. **BOUN attack packets** are packets to the victim between the start and end times that the publisher prints (tables 1 and 2 of the description). One of them is enough for an
   attack window. The third TCP attack starts at 279.97 s, so the window 270 to 280 s counts with 0.03 s of attack. By these times there are 13 TCP and 12 UDP attack windows.
8. **T15's rule on BOUN:** T15 refuses a calm period under 10 minutes. Here the same two conditions are used on 80 s.
9. **Rivals.** Entropy: weight 0.13 and margin 0.01, the values of the source (section 7.1.3), which used 1-second windows; here they are 10 and 60 s. Counted on packets, forward packets
   for flow data. An alarm freezes the average and so the limit. It starts at the first calm window and runs on, on CIC-IDS2017 from Monday to Wednesday to Friday. One destination alone: entropy 0.
   Isolation Forest: scikit-learn 1.5.2 defaults. Autoencoder: scikit-learn's MLPRegressor with 3 hidden units (half of the 6 inputs) and scaled inputs, otherwise defaults; score: mean squared
   error. Both are fitted on the first two thirds of the calm period, with b and c from there, so that the last third is new to them when it sets the cut-off. They are not fitted again.
10. **Verdicts.** "90% of the attack windows of the floods" is counted over all flood windows of a network together; each flood is shown beside it. The two BOUN recordings are one network.
   For the rivals with 5 seeds the medians count. "Better than counting flows" and "better than the learned rivals" look at the two new networks and at floods only. The last one is yes only if it
   is yes against both rivals, so nobody has to choose "the better" one.
11. **Per flow:** on 20-02 the 496,063 prepared test flows of the earlier experiments, on CIC-IDS2017 all flows of the two test files. A rival that names a target flags all its flows in that window.
12. **95% ranges:** 1,000 draws of 5-minute blocks, seed 42. For methods with seeds: the run with seed 42. A draw without a given attack is left out for that attack.
13. **CIC-IDS2017 times:** the first attack flow is known to the minute only, so the time to the first alert is a multiple of 60 s. Repeated rows are kept, as on the other days.

## Version 2, written on 30 December 2026 after the review of the development day, before any run on the new networks
Version 1 stays tagged as `detector-frozen` and its 32 rows stay published. It was not run on the test data. Everything below was decided with the results on 20-02
in view, which is what a development day is for. Version 2 gets the tag `detector-frozen-2`. What is not named here stays as above.

**Why.** The list of margins jumped from 0 to 1 doubling. Margin 0 gave 74 false alarms (176 with 60-second windows), margin 1 lost 35 windows of the HTTP flood; the useful values lie between.
And stage 2 stopped while up to c_F = 684 flows were still left, so it missed 38% of the attack flows with 10-second windows.

1. **Margins:** d in {0, 0.25, 0.5, 0.75, 1, 1.25, 1.5, 2}. **Signals:** {F, P}, {F}, {P}. S is dropped: it never caught a window that F and P missed. **k = 1** only. 24 settings.
2. **Choice:** one setting for both window lengths. Among the settings that catch at least 95% of the windows of both floods at 10 s and at 60 s, the one with the fewest
   false alarms, both lengths added. Tie: larger d.
3. **Stage 2:** mark sources from the top until the rest is at or below b_x(a), the target's own usual level, without c_x. Known price: at a target with no traffic in the calm
   period every source of an alerted window is marked, normal visitors too. Report how many normal flows to the victim are flagged. Limit of 1,000 sources as before.
4. **BOUN attack windows:** a window counts as an attack window if at least 1 second of it lies inside an attack. With less, it counts neither for nor against: an alert for the victim there is
   neither right nor false. This concerns 270 to 280 s of the TCP file (0.03 s). Leaves 12 TCP and 12 UDP windows.
5. **"Better than" (counting flows, and each learned rival):** on both new networks at least as many flood windows caught and at most as many false alarms, and strictly better in at least one of these numbers.
   Before, equal catches with fewer false alarms would not have counted. "Works on a new network" is unchanged.
6. **The rivals get a development day too**, otherwise a win over them is cheap. One setting for both window lengths, medians of the 5 seeds, chosen as follows: among the settings with at most 10 false
   alarms per hour at both lengths, the highest mean share of the four (two floods, two lengths). Tie: fewer false alarms, then the first in the list. If none stays under 10: the fewest false alarms.
   - Entropy: weight {0.05, 0.13, 0.3}, margin {0.01, 0.02, 0.05, 0.1, 0.2}.
   - Isolation Forest: samples per tree {256, 4096}. Autoencoder: hidden units {2, 3, 4}. Both: cut-off at the 99.9th or 99.99th percentile of the scores in the last third of the calm period, their maximum, 2 or 5 times the maximum.
   - The version with the source's values or the library's defaults stays in the report as a second line. The verdict uses the set version.
7. **"Without c" in the later test of the parts** means c_x = 1.

**Expected on 20-02**, computed separately from the saved tables before this was written: {F, P}, d = 0.75. 10 s: 377 of 378 and 49 of 49 windows, 1 false alarm. 60 s: 63 of 64 and 14 of 14, 4 false alarms.

**Settled while building version 2**, on 31 December 2026, before the tag `detector-frozen-2`. No rule above is changed.
- The gate holds: 20-02 gives exactly the numbers expected above.
- The rivals' settings by point 6: entropy weight 0.13, margin 0.2; Isolation Forest 256 samples, 2 times the maximum; autoencoder 4 hidden units, 2 times the maximum.
  Shares and false alarms are medians of the 5 seeds, each taken by itself. False alarms of both lengths are added.
- **A weakness of points 5 and 6, seen before the test:** no setting of the Isolation Forest with at most 10 false alarms per hour catches anything. The chosen one never gives an alarm, on 20-02.
  A method that is always silent has no false alarms, so by point 5 nothing with even one false alarm is "better" than it. If the forest is silent on the new networks too, the verdict
  "better than the learned rivals" is no for that reason alone. The rule stays; the answer for each rival is given beside it.
- The learned rivals still get all three signals, S too. Percentiles of scores use linear interpolation.
- The BOUN window that does not count (point 4) is left out for the victim only. An alert for another address in it is false. The hours stay the same.

## The parts, the window length and the live version (T30), written on 1 January 2027 before any of it was run
The test result stands (44 of 50 and 24 of 24). Nothing about the detector changes, there is no version 3, and nothing below is a new test: both new networks have been seen.

1. **Parts:** F alone; P alone; F, P and S; without b (b = 0); without c (c = 1); without stage 2 (every flow of an alerted target is flagged). m_x is learned again in the same way for each, margin 0.75.
   On 20-02 (10 and 60 s), CIC-IDS2017 and BOUN. Without b means b = 0 everywhere: in the relative level, in the highest calm level and in stage 2, which then marks every source, up to the limit of 1,000.
   S alone, named in the first plan, is dropped. If a part does better than the whole on a network, it stays an explanation.
2. **Window length:** 5, 10, 20, 30 and 60 s, same margin, on 20-02 only. No window length is chosen from it.
3. **Live version** on Kafka and Spark: recorded flows of 20-02 at real speed, 10:10 to 10:20 (HTTP flood) and 13:10 to 13:20 (UDP flood). Each flow is sent at its end, as way B dates it. The rule is imported, not written again.
   Done when every F and P, every alert and every marked source equals the offline tables made before the test.
