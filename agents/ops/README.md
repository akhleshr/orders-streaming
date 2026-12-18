# agents/ops/ — A3: ops agent (read-only)

Explains pipeline problems to the data team. It **reads**, it never changes anything.

1. **Gathers facts:** DQ check results, dynamic table states and refresh errors, bronze/silver freshness,
   DQ task state (Snowflake); connector status (Kafka Connect); job states (Flink); consumer lag (Kafka);
   latest minute written (Postgres); recent ERROR lines (Docker logs).
2. **Rule hints:** simple rules point at the likely problem, so it is useful even with no AI
   (e.g. "bronze is fresh but silver is 73 min behind, and these dynamic tables are SUSPENDED").
3. **AI explanation:** sends facts + hints to a Snowflake Cortex model (`AI_COMPLETE`)
   using your own Snowflake login, and prints status, what is wrong, likely cause, fix steps and how to confirm.

```bash
.venv/bin/pip install -r agents/ops/requirements.txt
.venv/bin/python agents/ops/ops_agent.py          # full report
.venv/bin/python agents/ops/ops_agent.py --no-ai  # facts + rule hints only
```
Reports are saved to `reports/` (ignored by Git).
Models are tried in order from `OPS_MODELS` until one is available in your account.
On AWS (later): a CloudWatch alarm triggers it as a Lambda and it posts the report to Slack or a GitHub issue.
