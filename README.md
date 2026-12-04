# forecast-stream-cs

A C# / .NET 8 service that reads hourly wind and solar forecasts from Kafka, checks them against a data
contract, stores accepted rows in DuckDB and sends rejected messages to a second topic with the reason.
The input is the `forecast.v1` event of
[de-weather-to-power](https://github.com/serikov-power-markets/de-weather-to-power).

```
forecasts.dayahead.v1 -> parse -> contract -> duplicates -> stuck feed -> DuckDB: accepted, lineage, outbox
                                                                       -> forecasts.rejected.v1 (header: reason)
```

## Rules

| Reason | Rule |
|---|---|
| `not_json`, `schema`, `field` | JSON object, schema `forecast.v1`, all fields present with the right type |
| `tech`, `range` | onshore, offshore or solar; 0 <= forecast <= capacity |
| `time` | timestamps with offset, full hour, inside the German delivery day |
| `duplicate`, `conflicting_duplicate` | one row per run, technology and hour; the first message wins |
| `frozen` | the same value for 6 or more consecutive hours (zero and full capacity excluded) |
| `missing_hours` | a delivery day with fewer accepted hours than it has (23, 24 or 25); reported, rows are kept |

**Lineage.** Every message read is recorded with topic, partition, offset, receive time, SHA-256 of the payload
and outcome. An accepted row carries the hash of its message.

**Reprocessing.** Accepted rows, lineage and pending rejections are written in one transaction, rejections are
published next and offsets are committed last. A message read again from the same offset is skipped; the same
event published again is rejected as a duplicate. Neither adds a row.

## Run

Needs the .NET 8 SDK, a Kafka broker on `127.0.0.1:9092` and Python with `kafka-python` for the checks.

```
dotnet test -c Release
dotnet build -c Release
python tools/synthetic.py 20 data/clean.jsonl   # or tools/export.py <forecasts.duckdb> data/clean.jsonl
bash tools/e2e.sh data/clean.jsonl run1
```

## Results

Local broker (Apache Kafka 4.3.2, one node), Windows 11 laptop (i7-8550U, 16 GB), 4 December 2026.

- 6,768 events exported from 94 forecast runs of de-weather-to-power: all accepted, values identical.
- Injected into a copy: 84 defective messages of nine kinds and 5 removed hours. The service rejected 84
  messages, with the expected count for every reason, and accepted 6,699 rows.
- `tools/reference.py`, the same rules written separately in Python, gives the same rows, values and counts. The
  `decode()` function of de-weather-to-power rejects the same 35 messages as the contract rules here
  (it has no duplicate or stuck-feed rule).
- Reading the topic a second time, with the same or a new consumer group, adds no rows.
- Throughput for 216,000 synthetic messages (read, validate, store): about 8,000 to 18,000 messages per second
  across repeated runs; the database step takes most of the time.

## Limitations

- Tested on a local single-node broker only. Not operated in production.
- One run of the consumer reads what is in the topic at its start and handles it as one batch in memory. It is
  a batch job, not a continuously running service.
- The lineage keys and the stored rows of the affected runs are read in full for each batch, which will not
  scale to a large history.
- Delivery of rejections is at least once: a crash between publishing and marking them sends them again with the
  same key. Gap records are repeated when a later batch arrives.
- A stuck feed is detected within a batch and against stored rows, but rows accepted earlier are not withdrawn.
- One consumer instance, since DuckDB takes one writing process. No schema registry, security or monitoring.
