using DuckDB.NET.Data;

namespace ForecastStream.Core;

public sealed record Rejection(string Topic, int Partition, long Offset, string Reason, byte[] Value);
public sealed record Result(int Accepted, int Rejected, int Replayed);

/// <summary>DuckDB store. One batch is one transaction: accepted rows, lineage of every message and the
/// rejections still to be published are committed together or not at all.</summary>
public sealed class Store : IDisposable
{
    /// <summary>Identical non-zero values below capacity over this many consecutive hours are a stuck feed.</summary>
    public const int FrozenHours = 6;

    private readonly DuckDBConnection _db;

    public Store(string path)
    {
        _db = new DuckDBConnection($"Data Source={path}");
        _db.Open();
        Execute("""
            CREATE TABLE IF NOT EXISTS accepted (
                run_id VARCHAR, tech VARCHAR, ts_utc TIMESTAMP, run_created_at TIMESTAMP, delivery_date VARCHAR,
                status VARCHAR, forecast_mw DOUBLE, capacity_mw DOUBLE, sha256 VARCHAR,
                PRIMARY KEY (run_id, tech, ts_utc));
            CREATE TABLE IF NOT EXISTS lineage (
                topic VARCHAR, part INTEGER, pos BIGINT, sha256 VARCHAR, received_at TIMESTAMP, outcome VARCHAR,
                PRIMARY KEY (topic, part, pos, sha256));
            CREATE TABLE IF NOT EXISTS outbox (
                topic VARCHAR, part INTEGER, pos BIGINT, reason VARCHAR, payload BLOB, published BOOLEAN);
            CREATE OR REPLACE VIEW latest_forecast AS
                SELECT * FROM accepted
                QUALIFY row_number() OVER (PARTITION BY ts_utc, tech ORDER BY run_created_at DESC, run_id DESC) = 1;
            """);
    }

    public Result Process(IReadOnlyList<Message> batch)
    {
        using var tx = _db.BeginTransaction();

        var seen = new HashSet<(string, int, long, string)>();
        using (var r = Reader("SELECT topic, part, pos, sha256 FROM lineage"))
            while (r.Read()) seen.Add((r.GetString(0), r.GetInt32(1), r.GetInt64(2), r.GetString(3)));

        var fresh = batch.Where(m => seen.Add((m.Topic, m.Partition, m.Offset, m.Sha256)))
            .Select(m => (Message: m, Parsed: Contract.Parse(m.Value))).ToList();
        var outcome = fresh.Select(f => f.Parsed.Reason).ToArray();

        var stored = Load(fresh.Where(f => f.Parsed.Event is not null).Select(f => f.Parsed.Event!.RunId).ToHashSet());

        // duplicates: the first message for a key wins
        var candidates = new Dictionary<(string, string, DateTime), int>();
        for (var i = 0; i < fresh.Count; i++)
        {
            if (fresh[i].Parsed.Event is not { } e) continue;
            if (stored.TryGetValue(e.Key, out var old)) outcome[i] = Same(old, e) ? "duplicate" : "conflicting_duplicate";
            else if (candidates.TryGetValue(e.Key, out var first))
                outcome[i] = Same(fresh[first].Parsed.Event!, e) ? "duplicate" : "conflicting_duplicate";
            else candidates.Add(e.Key, i);
        }

        // stuck feed: judged per run and technology, together with the hours already stored
        var all = candidates.Values.Select(i => (Event: fresh[i].Parsed.Event!, Index: i))
            .Concat(stored.Values.Select(e => (Event: e, Index: -1)));
        foreach (var group in all.GroupBy(x => (x.Event.RunId, x.Event.Tech)))
        {
            var rows = group.OrderBy(x => x.Event.TsUtc).ToList();
            for (int start = 0, end = 1; end <= rows.Count; end++)
            {
                if (end < rows.Count && rows[end].Event.ForecastMw == rows[start].Event.ForecastMw
                    && rows[end].Event.TsUtc - rows[end - 1].Event.TsUtc == TimeSpan.FromHours(1)) continue;
                var value = rows[start].Event;
                if (end - start >= FrozenHours && value.ForecastMw > 0 && value.ForecastMw < value.CapacityMw)
                    foreach (var x in rows.GetRange(start, end - start))
                        if (x.Index >= 0) outcome[x.Index] = "frozen";
                start = end;
            }
        }

        var accepted = 0;
        using (var rows = _db.CreateAppender("accepted"))
        using (var lineage = _db.CreateAppender("lineage"))
        using (var outbox = _db.CreateAppender("outbox"))
        {
            for (var i = 0; i < fresh.Count; i++)
            {
                var (m, (e, _)) = fresh[i];
                lineage.CreateRow().AppendValue(m.Topic).AppendValue((int?)m.Partition).AppendValue((long?)m.Offset)
                    .AppendValue(m.Sha256).AppendValue((DateTime?)m.ReceivedAt).AppendValue(outcome[i] ?? "accepted").EndRow();
                if (outcome[i] is { } reason)
                {
                    outbox.CreateRow().AppendValue(m.Topic).AppendValue((int?)m.Partition).AppendValue((long?)m.Offset)
                        .AppendValue(reason).AppendValue(m.Value).AppendValue((bool?)false).EndRow();
                    continue;
                }
                accepted++;
                rows.CreateRow().AppendValue(e!.RunId).AppendValue(e.Tech).AppendValue((DateTime?)e.TsUtc)
                    .AppendValue((DateTime?)e.RunCreatedAt).AppendValue(e.DeliveryDate.ToString("yyyy-MM-dd"))
                    .AppendValue(e.Status).AppendValue((double?)e.ForecastMw).AppendValue((double?)e.CapacityMw)
                    .AppendValue(m.Sha256).EndRow();
            }
        }
        tx.Commit();
        return new Result(accepted, fresh.Count - accepted, batch.Count - fresh.Count);
    }

    /// <summary>Delivery days of a run and technology with fewer accepted hours than the day has.</summary>
    public List<(string RunId, string Tech, string Day, int Missing)> Gaps()
    {
        var gaps = new List<(string, string, string, int)>();
        using var r = Reader("SELECT run_id, tech, delivery_date, count(*) FROM accepted GROUP BY ALL ORDER BY ALL");
        while (r.Read())
        {
            var missing = Contract.HoursInDay(DateOnly.ParseExact(r.GetString(2), "yyyy-MM-dd")) - (int)r.GetInt64(3);
            if (missing > 0) gaps.Add((r.GetString(0), r.GetString(1), r.GetString(2), missing));
        }
        return gaps;
    }

    public List<Rejection> Unpublished()
    {
        var list = new List<Rejection>();
        using var r = Reader("SELECT topic, part, pos, reason, payload FROM outbox WHERE NOT published ORDER BY topic, part, pos");
        while (r.Read())
        {
            using var payload = r.GetStream(4);
            using var copy = new MemoryStream();
            payload.CopyTo(copy);
            list.Add(new Rejection(r.GetString(0), r.GetInt32(1), r.GetInt64(2), r.GetString(3), copy.ToArray()));
        }
        return list;
    }

    public void MarkPublished() => Execute("UPDATE outbox SET published = true WHERE NOT published");

    public long Count(string table)
    {
        using var command = _db.CreateCommand();
        command.CommandText = $"SELECT count(*) FROM {table}";
        return Convert.ToInt64(command.ExecuteScalar());
    }

    public void ExportCsv(string path) => Execute(
        "COPY (SELECT run_id, tech, strftime(ts_utc, '%Y-%m-%dT%H:%M:%S') AS ts_utc, forecast_mw, capacity_mw, sha256 " +
        $"FROM accepted ORDER BY run_id, tech, ts_utc) TO '{path.Replace("'", "''")}' (HEADER)");

    private Dictionary<(string, string, DateTime), ForecastEvent> Load(HashSet<string> runIds)
    {
        var map = new Dictionary<(string, string, DateTime), ForecastEvent>();
        if (runIds.Count == 0) return map;
        using var r = Reader("SELECT run_id, run_created_at, delivery_date, status, ts_utc, tech, forecast_mw, capacity_mw FROM accepted");
        while (r.Read())
        {
            if (!runIds.Contains(r.GetString(0))) continue;
            var e = new ForecastEvent(r.GetString(0), r.GetDateTime(1), DateOnly.ParseExact(r.GetString(2), "yyyy-MM-dd"),
                r.GetString(3), r.GetDateTime(4), r.GetString(5), r.GetDouble(6), r.GetDouble(7));
            map.Add(e.Key, e);
        }
        return map;
    }

    // DuckDB keeps microseconds, .NET keeps 100 ns ticks
    private static bool Same(ForecastEvent a, ForecastEvent b) =>
        a.ForecastMw == b.ForecastMw && a.CapacityMw == b.CapacityMw && a.Status == b.Status
        && a.DeliveryDate == b.DeliveryDate
        && a.RunCreatedAt.Ticks / 10 == b.RunCreatedAt.Ticks / 10;

    private DuckDBDataReader Reader(string sql)
    {
        var command = _db.CreateCommand();
        command.CommandText = sql;
        return command.ExecuteReader();
    }

    private void Execute(string sql)
    {
        using var command = _db.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    public void Dispose() => _db.Dispose();
}
