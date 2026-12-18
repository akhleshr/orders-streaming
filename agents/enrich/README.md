# agents/enrich/ — not used (decision record)

We first tried a small model in the Flink stream to tag "unusual" orders.
For a numeric check like "amount >= 2,000" a model adds cost, delay and a new failure point,
and a rule is faster and always right. So the stream uses a plain business rule
(`flink/job.py`, step 5) and AI stays where it helps this data platform:

- **A2 insight agent** on gold data (Snowflake Cortex Agent + semantic view)
- **A3 ops agent** that explains pipeline problems to the data team

If order text (notes, support messages) is added later, tag it in SILVER with Snowflake AI
functions in SQL: batch, cheap, and no model in the stream.
