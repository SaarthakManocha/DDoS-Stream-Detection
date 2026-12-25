# DDoS-Stream-Detection

Solo sixth-semester Big Data Analytics project (CBIT Hyderabad). A Kafka + Spark
pipeline that classifies network flows as benign or attack, built around
docs/reference/base-paper.pdf and then extended.
Faculty expects a presentation and a working demo of high quality.
College reopens 4 January 2027.

Three phases, in this order: build the paper completely (docs/paper-coverage.md), improve the algorithms,
write the owner's research paper. Do not start a phase before the one before it is finished.

## Read before starting
1. docs/progress.md    - where things stand
2. docs/tasks.md       - what to do next, with done-when checks
3. docs/architecture.md, docs/dataset.md
4. docs/paper-coverage.md - every part of the paper and whether it is built
5. docs/paper-notes.md - the paper's numbers are unreliable; never use them as targets

## Division of work
- Claude Code (you): all code, builds, runs, tests.
- The Claude chat: research, verification, report and slide content.
  Put questions for it in docs/handoff.md and read its answers there.

## Environment
- Windows laptop, PowerShell, 16 GB RAM, about 555 GB free.
- WSL2 is present with no Linux distribution. Check that Docker Desktop is running before building.
- Run everything through Docker Compose. Do not install Spark or Kafka on Windows.
- Spark runs in local mode with one Kafka broker. Call it single-node, never a cluster.

## Rules
- All project files stay inside this folder. Do not read or change anything else in Downloads.
- Never commit data/.
- Do not submit the dataset registration form or accept licences without the owner's explicit yes.
- No attack traffic is generated or sent anywhere: the demo replays recorded flows,
  and blocking is a simulated list.
- Report only numbers that a committed script produced. Record command, seed and date.
- After each work session, update docs/progress.md and tick docs/tasks.md.
- Commit when a task passes its done-when check.

## GitHub
- Repo: https://github.com/SaarthakManocha/DDoS-Stream-Detection (remote origin, branch main).
- The owner has approved pushing to main without asking after each finished task (T3, T4, ...)
  and at the end of each work session.
- Before each push: run the unit tests, update docs/progress.md and docs/tasks.md, and update the
  status note and Progress table in README.md so that they match what has really run.
- Put a result in README.md only if it came from real data and a committed script. Mark it
  "preliminary" until the chat has reviewed it. Never call a made-up-row test a result.
- If a task fails or is half done, push the log entry that says so. Do not mark it done.
- Check `git status` before committing: no data, models, PDFs, credentials or personal details.
- Never force-push, rewrite pushed history, change the repo's visibility or delete anything on
  GitHub without the owner's explicit yes.
- If a push fails, note it in docs/progress.md and carry on with the work.

## How to talk to the owner
- Direct and critical. Say what is wrong before what is fine.
- Mark claims [Certain], [Likely] or [Guessing].
- He must defend this in a viva: explain each design choice in a few plain lines.
