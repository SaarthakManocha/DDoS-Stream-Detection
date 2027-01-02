# Architecture

    Parquet sample -> replay producer -> Kafka topic "flows"
                   -> Spark Structured Streaming + saved MLlib pipeline
                   -> predictions -> terminal, live page and simulated block list

Offline: CSV -> src/prepare_data.py -> Parquet -> training -> saved PipelineModel.
Local disk is enough on one machine, and the demo uses only that. Hadoop storage exists beside it because the paper's Fig. 3 has it (see T22 below).
Streaming uses the Spark-Kafka connector (spark-sql-kafka, matching Spark 3.5.4), built into the image.
Demo model: Logistic Regression trained on 01-12. On 03-11 it beat Random Forest on false alarms and
recall. That choice used 03-11, so 03-11 is no longer a clean test of it.
Live page: served by the scorer itself with Python's standard library, so there is no extra service, dependency
or internet use. Terminal and page read the same totals. If the page cannot start, scoring goes on.
Block list: the source address of every flagged flow, with no threshold and no use of labels. It is simulated, and
it lists the victim too, because some attack flows are recorded from the victim's side.

## Evaluation decisions
- Drop identifiers from features: flow ID, IPs, timestamp, SimillarHTTP, Inbound.
  Inbound may track the label closely; check before any use.
- Train with and without destination and source ports; a large gap suggests leakage.
- Prefer a time-ordered split within a day. A random split puts near-identical
  flows on both sides.
- Benign is a tiny class: use class weights or downsampled attacks for training, and
  say which. Sampling changes the class ratio, so precision depends on the sample.
- Do not use accuracy as the headline metric.
- Same preprocessing for training and streaming (one saved pipeline).

## Other network (T12)
CSV -> src/prepare_ids2018.py (explicit name and label maps, stops on anything unknown) -> data/processed_ids2018
-> src/compare_networks.py (units and medians, no model) -> src/new_network.py (train on 01-12, test on 20-02 and 21-02).
fwd_header_length_1 is left out there because it is a duplicate the other data lacks. Models are saved in
data/models/new_network, apart from the demo's.

## Training on both networks (T13)
src/check_reversed.py (labels, no model) -> src/adapt_network.py: before (saved T12 models), after (01-12 + 20-02, every
dataset and class at equal total weight), control (20-02 only). Tests: N (benign 22-02, attacks 21-02) and 03-11. All of it twice,
with and without the window and segment-size columns. Models go to data/models/adapt_network; the demo does not use them.

## Counting per target (T15)
Raw CSVs -> src/watch_crowd.py: a Spark window aggregation counts flows per destination address every 10 seconds, then compares each count
with the address's own calm level and with a limit for the whole network. No model and no feature columns. The counting function
also runs on a stream: see the live alert below.

## Counting packets per target (T18, offline only)
src/watch_packets.py reads the raw 20-02 file once and counts flows and forward packets per address and window, first by the start of a flow, then by its end. It calls baseline() and flag() of watch_crowd.py
unchanged, so both quantities get the same rule. It stops if flows alone no longer give the numbers of T15.

## Surviving a crash (T14)
replay.py gives every flow an ID, because the dataset's own flow_id repeats. With --checkpoint the scorer keeps its place in the topic
in a fixed folder; with --ledger it writes every scored flow to a file before Spark marks the batch done. That order means a crash can
repeat a batch but not lose one. Repeats are removed by flow ID. Together: at least once, made exactly once when counting.
The demo command does not use them: a kept checkpoint does not fit a new Kafka topic, and the demo starts from a clean broker.
src/crash_test.py runs on Windows (standard library only) because a container cannot kill its neighbour.

## Live per-target alert (T16)
src/prepare_alert.py (offline: limit, calm levels, flows to replay) -> src/replay_crowd.py -> Kafka topic "crowd" -> src/live_alert.py -> alert.html.
The stream calls count_windows() and flag() of watch_crowd.py, so there is one definition of the rule.
Append mode with a 5-second watermark: Spark gives out each window once, when it is final, so an alert is never taken back. The price is the wait.
A stream closes a window only when later data arrives, so the replay ends with one marker message whose own window is never counted.
It is separate from the scorer: other dataset, other topic, no model. Both pages use port 8050, so run one at a time.

## Two-stage detector, live (T30)
src/two_stage_replay.py --prepare (raw 20-02 file: two stretches; calm part of the offline table) -> src/two_stage_replay.py -> Kafka topic "two_stage" -> src/two_stage_live.py -> two_stage_live.html.
Spark does one count: flows and packets per window, target and source, append mode, 5-second watermark. Append mode gives out a window whole, in one batch, so the rest is a plain function per window:
sum to targets, then relatives(), alerts() and second_stage() of two_stage.py, the functions of the offline runs. One definition of the rule.
The live job learns b, c and m from the calm part only. It never holds later traffic or a label. The labels' first attack time is used only to state the delay.
A flow is sent at its end, because its packet count is not known before. For long flows that is the largest part of the delay.
The comparison uses the tables that were made before the live version existed.
**What the page shows (T31).** The rule compares (now + c) / (b + c) with a limit. Nobody can check that by looking, so the page shows plain counts: normal is b, the limit is the same rule solved for "now",
and "times above normal" is now divided by b. A unit test checks that the page's limit and the rule agree for every kind of address. The exact rule stands in the tab "How it works".
**How the pages are built (T32).** One HTML file each, no library. The browser asks for the newest numbers once a second and fills all panels from them, so the tabs still work after the demo has stopped. One band and one panel are visible at first.

## Models
Core: Logistic Regression, Random Forest, XGBoost.
XGBoost 3.0.5 (CPU build, `xgboost.spark`) sits in the same Spark pipeline as the other two: same cleaning, features,
class weights and seed, library defaults otherwise. The demo still uses Logistic Regression.

## The paper's experiment (T17)
src/paper_models.py -> data/models/paper/<run>/<model>, apart from the demo's models -> src/paper_figures.py (figures, docs/paper-comparison.md).
One pipeline per model: median, scaling, model. The first two are fitted once per run, so all six models get the same input.
K-Means only gives a cluster number. A last stage turns it into attack or benign, so its saved pipeline can score a stream like the others.
Destination Port is in because the paper has it. Our own models still leave it out.

## With and without Kafka and Spark (T20)
src/prepare_comparison.py writes one set of rows to data/with_without -> src/training_times.py (Spark against scikit-learn) and
src/stream_vs_batch.py (Kafka against batch) -> src/comparison_tables.py (docs/with-without.md).
Both sides read the same scaled files, so only the training differs. A flow keeps its ID from the file through Kafka to the ledger, so predictions are
compared flow by flow and not by totals, where two opposite errors would cancel out.

## Risk levels and simulated response (T21)
src/train_types.py (type model and cut-off, day 01-12 only -> data/models/response) -> src/risk_levels.py (all of 03-11 in a batch) and
stream_score.py --response (live) -> src/response_test.py (live against offline, time to block). The rules stand once, in src/respond.py, plain Python without Spark.
They need the flows in sending order, so each Spark batch is sorted by its place in the Kafka topic first. Topic with one partition: with more, that order would be lost.
State per source sits in the scorer's memory and is gone after a restart. Saving it would mean writing it together with the ledger; not done.
The option is off by default, so the reviewed demo runs as before.

## Hadoop storage (T22)
data/processed -> src/hdfs_storage.py store -> hdfs://namenode:9000/ddos/processed -> the same training code as T17 -> hdfs://namenode:9000/ddos/models/t22.
One name node (keeps the list of files) and one data node (keeps the blocks), one copy of each block. Two Compose services under the profile `hadoop`, so nothing else starts them. 256 MB heap each.
Files live in the named volumes hadoop-name and hadoop-blocks. `docker compose --profile hadoop down -v` deletes them; without `-v` they stay.
The number of copies is set in Spark too: in HDFS the client chooses it, and its default of 3 cannot be met with one data node.
No passwords: anyone inside the Docker network can write. Only the status page is open, to this laptop.

## Speed test (T10)
src/speed_tools.py prepare (messages, batch answers) -> for every run: new topic, stream_score.py with its speed-test options, speed_tools.py send -> speed_tools.py analyse -> docs/results/speed_test.json.
Waiting flows = end of the topic minus the place that the scorer reports to Kafka after each batch. Spark keeps its place to itself, so without that report Kafka could not say it.
They are counted at a random moment of each second, because Spark's batches start on full seconds. Times of single flows stay in memory until the run is over.
One partition can be read by only one Spark task at a time. So more threads help only together with more partitions; the demo keeps one, which also keeps the flows in order.

## Context for the models (T27, offline only)
src/context_features.py counts, on the whole raw files, how many flows and forward packets each target gets in every 10-second window, and gives each prepared flow three values of the window in which it ends:
log(1 + flows), log(1 + forward packets) and the target's share of all flows of that window. Counting must come before sampling, because sampling destroys rates.
The values are known only when the window is over. Addresses are used for counting and never given to a model. The live demo does not use this.

## A second way out of the scorer (T25, measurement only)
src/fast_test.py (Windows) -> for every run: two new topics, one of two scorers, speed_tools.py send -> fast_score.py analyse -> docs/results/fast_test.json.
- **Today (stream_score.py):** every batch is collected into one Python process. The live page needs that, but the work is not shared between threads.
- **New (fast_score.py):** each Spark task writes its results to a second Kafka topic with Spark's own Kafka writer. No Python touches them.
- **Clock.** The result topic is set to LogAppendTime, so Kafka stamps a result when it stores it. The default is the sender's clock. The analysis stops if the stamp is of the other kind.
- **At least once.** Spark's Kafka writer can repeat a batch after a crash. The flow ID tells repeats apart, as in T14.
- **What a batch is** comes from Spark's own record of its sizes; batches run one after another, so the end of the first one is the n-th result in time.

## One command (T19, T31)
demo.py (Windows, standard library) -> checks -> Kafka -> scorer on port 8050 and its replay, loaded and waiting -> Enter -> the two-stage detector on port 8051 and its replay -> Enter.
- **Parts.** Part 2 is the HTTP flood, `--part 3` the UDP flood from 13:13:30 to 13:18:00, `--part old` the counting rule of T16. Parts 3 and old run only when asked for, so that the plain command stays short.
- **What is ours.** Every container gets the label ddos-demo, and only labelled ones are removed. Kafka is stopped only if the demo started it; data/demo/kafka.json says so and outlives a crash.
- **Crash or still running?** A file lock tells. Windows frees it when the process ends, however it ends, so a second start after a crash is allowed and one beside a running demo is not.
- **Warm-up.** The scorer first sends itself 10 batches of 200 flows and waits for each. Java compiles the code it runs often, so the first batches are slow. These flows never reach the totals or the rules,
  otherwise the block of the attacker would start before the replay.
- **Start signal.** The replays load their flows first and then wait for a file in data/demo/<run>. Without that, Enter would be followed by the start of another Spark.
- **Part 2 gets ready after replay 1, not during it.** Both would share 4 cores, and the delays on the page would grow.
- **Docker Desktop stays open** at the end, also if the demo opened it: closing it would stop the containers of other projects.
- Each run leaves run.json, the logs and the response log in data/demo/<run>, outside Git.
