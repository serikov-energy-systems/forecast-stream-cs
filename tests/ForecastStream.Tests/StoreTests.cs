using System.Text;
using System.Text.Json;
using ForecastStream.Core;
using Xunit;

namespace ForecastStream.Tests;

public class StoreTests
{
    private static byte[] Event(int hour, double mw, string tech = "onshore", string schema = "forecast.v1",
        string runId = "r1", double capacity = 1000, string day = "2026-10-01", string? ts = null) =>
        JsonSerializer.SerializeToUtf8Bytes(new Dictionary<string, object>
        {
            ["schema"] = schema, ["run_id"] = runId, ["run_created_at"] = "2026-09-30T08:00:00.123456+00:00",
            ["delivery_date"] = day, ["status"] = "ok",
            ["ts_utc"] = ts ?? new DateTime(2026, 9, 30, 22, 0, 0).AddHours(hour).ToString("s") + "+00:00",
            ["tech"] = tech, ["forecast_mw"] = mw, ["capacity_mw"] = capacity,
        });

    private static List<Message> Batch(IEnumerable<byte[]> values, long from = 0) =>
        values.Select((v, i) => new Message("t", 0, from + i, DateTime.UtcNow, v)).ToList();

    private static List<byte[]> Day() => Enumerable.Range(0, 24).Select(h => Event(h, 100 + h)).ToList();

    private static Store Memory() => new(":memory:");

    [Theory]
    [InlineData("not json at all", "not_json")]
    [InlineData("[1,2]", "schema")]
    [InlineData("{\"schema\":\"forecast.v1\",\"run_id\":\"r\"}", "field")]
    public void MalformedMessagesGetAReason(string text, string reason) =>
        Assert.Equal(reason, Contract.Parse(Encoding.UTF8.GetBytes(text)).Reason);

    [Fact]
    public void ContractRulesAreApplied()
    {
        Assert.Equal("schema", Contract.Parse(Event(0, 1, schema: "forecast.v2")).Reason);
        Assert.Equal("tech", Contract.Parse(Event(0, 1, tech: "hydro")).Reason);
        Assert.Equal("range", Contract.Parse(Event(0, -1)).Reason);
        Assert.Equal("range", Contract.Parse(Event(0, 1001)).Reason);
        Assert.Equal("time", Contract.Parse(Event(0, 1, ts: "2026-09-30T22:30:00+00:00")).Reason);
        Assert.Equal("time", Contract.Parse(Event(0, 1, ts: "2026-09-30T22:00:00")).Reason);
        Assert.Equal("time", Contract.Parse(Event(30, 1)).Reason);
        Assert.Null(Contract.Parse(Event(0, 1)).Reason);
    }

    [Theory]
    [InlineData("2026-03-29", 23)]
    [InlineData("2026-10-25", 25)]
    [InlineData("2026-10-01", 24)]
    public void DaylightSavingDays(string day, int hours) =>
        Assert.Equal(hours, Contract.HoursInDay(DateOnly.Parse(day)));

    [Fact]
    public void ReplayOfTheSameOffsetsChangesNothing()
    {
        using var store = Memory();
        Assert.Equal(new Result(24, 0, 0), store.Process(Batch(Day())));
        Assert.Equal(new Result(0, 0, 24), store.Process(Batch(Day())));
        Assert.Equal(24, store.Count("accepted"));
        Assert.Equal(24, store.Count("lineage"));
    }

    [Fact]
    public void RepublishedMessagesAreDuplicatesAndChangedValuesConflict()
    {
        using var store = Memory();
        store.Process(Batch(Day()));
        var result = store.Process(Batch([Event(0, 100), Event(1, 999)], from: 24));
        Assert.Equal(new Result(0, 2, 0), result);
        Assert.Equal(["duplicate", "conflicting_duplicate"], store.Unpublished().Select(r => r.Reason));
        Assert.Equal(24, store.Count("accepted"));
    }

    [Fact]
    public void StuckValuesAreRejectedButNightZerosAreKept()
    {
        using var store = Memory();
        var values = Day();
        for (var h = 5; h < 11; h++) values[h] = Event(h, 500);
        values.AddRange(Enumerable.Range(0, 10).Select(h => Event(h, 0, tech: "solar")));
        var result = store.Process(Batch(values));
        Assert.Equal(6, result.Rejected);
        Assert.All(store.Unpublished(), r => Assert.Equal("frozen", r.Reason));
        Assert.Contains(store.Gaps(), g => g.Tech == "onshore" && g.Missing == 6);
    }

    [Fact]
    public void StuckRunContinuingAStoredOneIsFound()
    {
        using var store = Memory();
        store.Process(Batch(Enumerable.Range(0, 3).Select(h => Event(h, 500))));
        var result = store.Process(Batch(Enumerable.Range(3, 3).Select(h => Event(h, 500)), from: 3));
        Assert.Equal(new Result(0, 3, 0), result);
    }

    [Fact]
    public void RejectionsStayInTheOutboxUntilMarkedAndLineageKeepsTheHash()
    {
        using var store = Memory();
        var bad = Encoding.UTF8.GetBytes("{broken");
        store.Process(Batch([bad]));
        Assert.Equal(bad, Assert.Single(store.Unpublished()).Value);
        Assert.Equal(64, Batch([bad])[0].Sha256.Length);
        store.MarkPublished();
        Assert.Empty(store.Unpublished());
    }
}
