# Cold-Chain Guardian

Real-time decisions for refrigerated trucks, built on Confluent Cloud.

<p align="center">
  <img src="docs/overview.png" width="640" alt="Overview: three trucks get three different decisions (continue, inspect, divert to a cold hub), and the pipeline that makes them: Kafka, Flink, a streaming agent and Lightning Tables">
</p>

The picture above is the whole idea. Three trucks have a cooling problem, and each gets the decision that fits where it is. Below it is the pipeline on Confluent Cloud that makes the call. The sections that follow explain each part, and [Deploy it](#deploy-it-in-your-own-confluent-cloud-environment) shows how to run it in your own account.

## Why this exists

A refrigerated truck carrying vaccines has about 30 minutes once its cooling fails. After that the load is written off. Frozen food gets a little longer, insulin about the same.

In most fleets the control room learns about the failure from the driver's phone call, or from the temperature log at delivery. By then the choice is already made.

And the choice is not obvious. A truck that is 8 minutes from the customer should keep going. The same failure 80 minutes out, with a cold hub 15 minutes away, means a diversion. Someone has to weigh the cargo's time limit, the distance to the customer and the distance to the nearest hub, for every truck, all day.

Cold-Chain Guardian watches every truck as it drives and makes that call in seconds.

## What it does

For each truck that needs attention it gives one of three decisions:

| Decision | When |
|---|---|
| **CONTINUE** | All is normal, or the customer is close enough to beat the cargo's time limit |
| **INSPECT** | Something is wrong but fixable on the spot, for example a door left open while the cooling still works |
| **DIVERT TO HUB** | The cooling has failed and the nearest cold hub is the only place the cargo survives |

With each decision it writes:
- an instruction for the driver;
- a message for the customer, when they need to know;
- the reason, with the numbers behind it.

The team sees the fleet and every decision on a live dashboard.

### Example from a live run

![The Control Tower dashboard during a live run on Confluent Cloud](docs/live-dashboard.png)

The dashboard shows each truck on the left and the agent's decisions on the right. Two of those decisions, word for word:

> **TRK-01, vaccines worth ₹4.2 crore: DIVERT TO HUB, risk HIGH**
>
> The destination is 81 minutes away, which far exceeds the 30-minute limit. Lonavala Cold Hub is 14 minutes away, so diversion protects the cargo.
>
> *Customer message:* Your vaccine shipment is being diverted to Lonavala Cold Hub to keep it safe; please expect a delay of approximately 2 hours.

> **TRK-03, frozen seafood: INSPECT, risk MEDIUM**
>
> The door is open and the compressor still works, so the open door is the likely cause. Closing it lets the temperature recover; no diversion is needed.

## How it works

```
  trucks ──▶ truck_readings ──▶ truck_state ──▶ guardian agent ──▶ shipment_decisions ──▶ dashboard
            (Kafka topic)      (Flink: windows,   (Flink streaming    (Kafka topic,
                                anomaly detection, agent)              Lightning Table)
                                risk flags)
```

1. **Trucks stream their sensors to Kafka.** Six simulated trucks send cargo temperature, door state, compressor current and location every 2 seconds to the `truck_readings` topic (Avro, with Schema Registry).
2. **Flink builds a live picture of each truck.** `truck_state` turns the readings into 10-second windows. It uses Flink's built-in `ML_DETECT_ANOMALIES` to learn each truck's normal temperature and flag unusual rises. SQL adds three plain flags: *out of range*, *door open*, *cooling fault*.
3. **A streaming agent makes the call.** `shipment_decisions` sends every truck that needs attention to `coldchain_guardian_agent` with `AI_RUN_AGENT`. The agent's rules are written in plain English in [`sql/03-create-agent.sql`](sql/03-create-agent.sql), and it runs on a text model hosted by Confluent.
4. **People see it, and can ask about it.** The dashboard reads `truck_state` and `shipment_decisions` from Kafka. With Lightning Tables turned on for those two topics, anyone with access can query the current state of the fleet.

Everything runs inside Confluent Cloud. There are no servers to run, and the logic is five SQL files.

### The demo shift

The simulator repeats a 10-minute shift with three incidents:

| Minute | Truck | What happens | Decision |
|---|---|---|---|
| 0–2 | all six | Normal driving, while anomaly detection learns each truck | none |
| 3 | TRK-03, frozen seafood | Door left open at a stop; cooling still works | **INSPECT** |
| 4–5 | TRK-01, vaccines | Compressor fails 81 minutes from Mumbai; hub 14 minutes away | **DIVERT TO HUB** |
| 5+ | TRK-01 | At the hub on backup cooling | **INSPECT** before release |
| 7–8 | TRK-05, vaccines | Compressor weakens 8 minutes from Jaipur | **CONTINUE**, unload at once |

TRK-01 and TRK-05 have the same kind of failure and get opposite decisions. That is the point.

## Deploy it in your own Confluent Cloud environment

Allow about 15 minutes. It runs on Windows, macOS and Linux.

### 1. What you need

| You need | How to check |
|---|---|
| [uv](https://docs.astral.sh/uv/getting-started/installation/) (it installs Python 3.10 or later for you) | `uv --version` |
| Git | `git --version` |
| A Confluent Cloud environment with Schema Registry | Environment overview |
| A Kafka cluster in that environment (Basic is enough) | Cluster overview |
| A Flink compute pool in the same cloud and region as the cluster | Environment > Flink |
| Confluent-hosted text models in that region | `SHOW MODELS` in a Flink SQL workspace lists them |
| A Kafka API key, a Schema Registry API key and a Flink API key | Step 2 |

The account behind the Flink API key must be allowed to create tables, models and agents, and to run statements on the compute pool. The *FlinkDeveloper* role plus access to the cluster's topics is enough.

### 2. Add your settings

```bash
git clone https://github.com/gitramnag/coldchain-guardian.git
cd coldchain-guardian
cp .env.example .env        # Windows PowerShell: copy .env.example .env
```

Fill in the 14 values in `.env`. Each line in `.env.example` says where to find it in the Confluent Cloud console. Two catch people out:

- `CC_CATALOG` is the environment's **display name**, not its `env-…` ID.
- `CC_DATABASE` is the Kafka cluster's **display name**, not its `lkc-…` ID.

`.env` is in `.gitignore`. You can also set the same `CC_*` names as environment variables instead.

Test the settings. This only reads, it changes nothing:

```bash
uv run cc-setup --check
```

### 3. Create the pipeline

```bash
uv run cc-setup
```

This runs the files in `sql/` in order through the Flink REST API:

| File | Creates |
|---|---|
| `00-model.sql` | `coldchain_model`, the hosted text model the agent uses |
| `01-truck-readings.sql` | the `truck_readings` table, its topic and its Avro schema |
| `02-truck-state.sql` | `truck_state`: windows, anomaly detection and flags (runs all the time) |
| `03-create-agent.sql` | `coldchain_guardian_agent` and its rules |
| `04-shipment-decisions.sql` | `shipment_decisions`: the agent's decisions (runs all the time) |

You can run it again safely. Each statement has a fixed name, so a second run skips what exists and retries what failed.

### 4. Start the trucks and the dashboard

In one terminal:

```bash
uv run cc-trucks
```

In a second terminal (it opens http://localhost:8002):

```bash
uv run cc-dashboard
```

The first decision arrives after about 3 minutes, because anomaly detection needs 12 quiet windows first. TRK-01's diversion comes at about minute 4.

To read the decisions from the terminal:

```bash
uv run cc-setup --query "SELECT truck_id, decision, driver_instruction FROM shipment_decisions"
```

Optional: in the console, enable **Lightning Tables** on `truck_state` and `shipment_decisions` (Topics page), and open **Stream Lineage** to see the pipeline.

### 5. Remove it

Press Ctrl-C in both terminals, then:

```bash
uv run cc-teardown
```

This deletes the app's Flink statements, its three tables and the agent. It keeps `coldchain_model`; remove it with ``DROP MODEL `coldchain_model` `` if you want. Your cluster, compute pool and API keys are yours to keep or delete in the console.

## Try it without an account

```bash
git clone https://github.com/gitramnag/coldchain-guardian.git
cd coldchain-guardian
uv run cc-dashboard --mock
```

The offline demo plays the same shift at 2 seconds per window. The agent's rules are copied into Python ([`coldchain/rules.py`](coldchain/rules.py)), so it needs no cloud connection.

## Troubleshooting

| You see | Do this |
|---|---|
| `Missing Confluent Cloud settings` | The message lists each missing `CC_*` value and where to find it. |
| `cc-setup --check` fails on Flink with 401 | Use a Flink API key (environment level), not the Kafka key. |
| `Table … does not exist` or catalog errors | `CC_CATALOG` and `CC_DATABASE` must be display names. |
| `00-model.sql` fails | Hosted models are not available in that region or account. Run `SHOW MODELS`, then set `CC_MODEL` to one that is listed. |
| `No schema for truck_readings yet` from `cc-trucks` | Run `uv run cc-setup` first. |
| No decisions after 5 minutes | Query `truck_state`: `needs_attention` should turn true at about minute 3. Check that both always-on statements show RUNNING in the Flink console. |
| You want a clean start | `uv run cc-teardown`, then `uv run cc-setup`. |

## Limits worth knowing

- **The agent can disagree with its own rules.** In one live run, TRK-03 had an open door, working cooling and a temperature just out of range. On one window the agent chose DIVERT TO HUB, where its rules say INSPECT. A real fleet would check each decision against the rules before acting on it.
- **One incident gives several decisions.** The agent runs on every 10-second window while a truck needs attention. The dashboard groups them; a real system would act only when the decision changes.
- **The data is simulated.** Trucks, routes, times, customers and values are made up for the demo.
- **The dashboard is for one person on one machine.** It listens on 127.0.0.1 only and has no login.

## Project layout

| Path | What it is |
|---|---|
| `sql/00-…04-*.sql` | The model, the source table, `truck_state`, the agent and `shipment_decisions` |
| `coldchain/setup_flink.py` | `cc-setup` (with `--check` and `--query`) and `cc-teardown` |
| `coldchain/creds.py` | Reads the `CC_*` settings |
| `coldchain/fleet.py` | The six trucks and the scripted incidents |
| `coldchain/trucks.py` | The Kafka producer (`cc-trucks`) |
| `coldchain/dashboard.py`, `coldchain/static/` | The Control Tower dashboard (`cc-dashboard`) |
| `coldchain/rules.py`, `coldchain/mock.py` | The decision rules in Python, for the offline demo and the tests |
| `tests/` | Run with `uv run pytest` |

## Credits

The Flink patterns follow Confluent's [quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) (Apache 2.0). If you have deployed its *Agentic Pit Decisions* lab in a folder next to this one, Cold-Chain Guardian reads that lab's settings file automatically and needs no `.env`.

Licensed under Apache 2.0.
