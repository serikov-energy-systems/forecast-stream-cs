using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace ForecastStream.Core;

/// <summary>One message as read from the broker, with its position.</summary>
public sealed record Message(string Topic, int Partition, long Offset, DateTime ReceivedAt, byte[] Value)
{
    public string Sha256 => Convert.ToHexString(SHA256.HashData(Value)).ToLowerInvariant();
}

/// <summary>A forecast.v1 event of de-weather-to-power (one delivery hour and technology).</summary>
public sealed record ForecastEvent(string RunId, DateTime RunCreatedAt, DateOnly DeliveryDate, string Status,
    DateTime TsUtc, string Tech, double ForecastMw, double CapacityMw)
{
    public (string, string, DateTime) Key => (RunId, Tech, TsUtc);
}

public static class Contract
{
    public const string Schema = "forecast.v1";
    public static readonly string[] Techs = ["onshore", "offshore", "solar"];
    private static readonly TimeZoneInfo Berlin = TimeZoneInfo.FindSystemTimeZoneById("Europe/Berlin");
    private static readonly Regex HasOffset = new(@"(Z|[+-]\d{2}:\d{2})$", RegexOptions.Compiled);

    /// <summary>Returns the event, or null and the reason code of the first failed rule.</summary>
    public static (ForecastEvent? Event, string? Reason) Parse(byte[] value)
    {
        JsonDocument doc;
        try { doc = JsonDocument.Parse(value); }
        catch (JsonException) { return (null, "not_json"); }
        using (doc)
        {
            var e = doc.RootElement;
            if (e.ValueKind != JsonValueKind.Object || Text(e, "schema") != Schema) return (null, "schema");

            string? runId = Text(e, "run_id"), created = Text(e, "run_created_at"), day = Text(e, "delivery_date"),
                status = Text(e, "status"), ts = Text(e, "ts_utc"), tech = Text(e, "tech");
            double? mw = Number(e, "forecast_mw"), cap = Number(e, "capacity_mw");
            if (runId is null || created is null || day is null || status is null || ts is null || tech is null
                || mw is null || cap is null) return (null, "field");

            if (!Techs.Contains(tech)) return (null, "tech");
            if (!(0 <= mw && mw <= cap)) return (null, "range");

            if (!Utc(created, out var createdUtc) || !Utc(ts, out var tsUtc)
                || !DateOnly.TryParseExact(day, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var date)
                || tsUtc.Ticks % TimeSpan.TicksPerHour != 0
                || DateOnly.FromDateTime(TimeZoneInfo.ConvertTimeFromUtc(tsUtc, Berlin)) != date)
                return (null, "time");

            return (new ForecastEvent(runId, createdUtc, date, status, tsUtc, tech, mw.Value, cap.Value), null);
        }
    }

    /// <summary>Hours of one German delivery day: 23, 24 or 25.</summary>
    public static int HoursInDay(DateOnly day)
    {
        DateTime Start(DateOnly d) => TimeZoneInfo.ConvertTimeToUtc(d.ToDateTime(TimeOnly.MinValue), Berlin);
        return (int)(Start(day.AddDays(1)) - Start(day)).TotalHours;
    }

    private static string? Text(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    private static double? Number(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetDouble() : null;

    private static bool Utc(string text, out DateTime utc)
    {
        utc = default;
        if (!HasOffset.IsMatch(text)
            || !DateTimeOffset.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.None, out var parsed))
            return false;
        utc = parsed.UtcDateTime;
        return true;
    }
}
