using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using ForecastStream.Core;

const string Usage = """
    produce <file> [--topic T] [--broker B]           publish one message per line, key = tech
    consume --db F [--topic T] [--rejected T] [--broker B] [--group G] [--export F.csv]
    """;

string Option(string name, string fallback)
{
    var i = Array.IndexOf(args, name);
    return i >= 0 && i + 1 < args.Length ? args[i + 1] : fallback;
}

var broker = Option("--broker", "localhost:9092");
var topic = Option("--topic", "forecasts.dayahead.v1");

if (args.Length >= 2 && args[0] == "produce")
{
    using var producer = new ProducerBuilder<string, byte[]>(
        new ProducerConfig { BootstrapServers = broker, BrokerAddressFamily = BrokerAddressFamily.V4, Acks = Acks.All, EnableIdempotence = true }).Build();
    var sent = 0;
    var failed = 0;
    foreach (var line in File.ReadLines(args[1]))
    {
        var message = new Message<string, byte[]> { Key = Tech(line), Value = Encoding.UTF8.GetBytes(line) };
        while (true)
        {
            try { producer.Produce(topic, message, r => { if (r.Error.IsError) failed++; }); break; }
            catch (ProduceException<string, byte[]> e) when (e.Error.Code == ErrorCode.Local_QueueFull)
            { producer.Poll(TimeSpan.FromMilliseconds(100)); }
        }
        sent++;
    }
    producer.Flush(CancellationToken.None);
    Console.WriteLine($"sent={sent} failed={failed}");
    return failed == 0 ? 0 : 1;
}

if (args.Length >= 1 && args[0] == "consume")
{
    var rejectedTopic = Option("--rejected", "forecasts.rejected.v1");
    var watch = Stopwatch.StartNew();
    using var store = new Store(Option("--db", "data/forecasts.duckdb"));
    using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
    {
        BootstrapServers = broker, BrokerAddressFamily = BrokerAddressFamily.V4, GroupId = Option("--group", "forecast-stream"),
        EnableAutoCommit = false, AutoOffsetReset = AutoOffsetReset.Earliest,
    }).Build();

    // read everything that is in the topic now, so that a run of hours is judged as a whole
    using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = broker, BrokerAddressFamily = BrokerAddressFamily.V4 }).Build();
    var partitions = admin.GetMetadata(topic, TimeSpan.FromSeconds(10)).Topics[0].Partitions
        .Select(p => new TopicPartition(topic, p.PartitionId)).ToList();
    var ends = partitions.ToDictionary(p => p.Partition.Value,
        p => consumer.QueryWatermarkOffsets(p, TimeSpan.FromSeconds(10)).High.Value);
    var committed = consumer.Committed(partitions, TimeSpan.FromSeconds(10));
    var next = committed.ToDictionary(c => c.Partition.Value, c => c.Offset == Offset.Unset ? 0L : c.Offset.Value);
    consumer.Assign(committed.Select(c =>
        new TopicPartitionOffset(c.TopicPartition, c.Offset == Offset.Unset ? Offset.Beginning : c.Offset)));

    var batch = new List<Message>();
    var idle = Stopwatch.StartNew();
    while (ends.Any(e => next[e.Key] < e.Value))
    {
        var read = consumer.Consume(TimeSpan.FromMilliseconds(500));
        if (read is null)
        {
            if (idle.Elapsed > TimeSpan.FromSeconds(30)) throw new TimeoutException("broker stopped delivering");
            continue;
        }
        idle.Restart();
        if (read.Offset.Value >= ends[read.Partition.Value]) continue;
        batch.Add(new Message(read.Topic, read.Partition.Value, read.Offset.Value, DateTime.UtcNow, read.Message.Value ?? []));
        next[read.Partition.Value] = read.Offset.Value + 1;
    }
    var readSeconds = watch.Elapsed.TotalSeconds;
    var result = store.Process(batch);
    var storeSeconds = watch.Elapsed.TotalSeconds - readSeconds;

    // publish rejections after the database commit and commit offsets last (at least once)
    var rejections = store.Unpublished();
    using (var producer = new ProducerBuilder<string, byte[]>(
               new ProducerConfig { BootstrapServers = broker, BrokerAddressFamily = BrokerAddressFamily.V4, Acks = Acks.All, QueueBufferingMaxMessages = 1_000_000 }).Build())
    {
        var failed = 0;
        foreach (var r in rejections)
            producer.Produce(rejectedTopic, new Message<string, byte[]>
            {
                Key = $"{r.Topic}/{r.Partition}/{r.Offset}", Value = r.Value,
                Headers = new Headers { { "reason", Encoding.UTF8.GetBytes(r.Reason) } },
            }, d => { if (d.Error.IsError) failed++; });
        var gaps = result.Accepted + result.Rejected > 0 ? store.Gaps() : [];
        foreach (var g in gaps)
            producer.Produce(rejectedTopic, new Message<string, byte[]>
            {
                Key = $"{g.RunId}/{g.Tech}/{g.Day}", Value = Encoding.UTF8.GetBytes($"{{\"missing_hours\":{g.Missing}}}"),
                Headers = new Headers { { "reason", "missing_hours"u8.ToArray() } },
            }, d => { if (d.Error.IsError) failed++; });
        producer.Flush(CancellationToken.None);
        if (failed > 0) throw new InvalidOperationException($"{failed} rejections were not acknowledged");
        store.MarkPublished();
        Console.WriteLine($"read={batch.Count} accepted={result.Accepted} rejected={result.Rejected} " +
                          $"replayed={result.Replayed} gaps={gaps.Count}");
    }
    if (batch.Count > 0)
        consumer.Commit(next.Select(n => new TopicPartitionOffset(topic, n.Key, n.Value)));

    var seconds = watch.Elapsed.TotalSeconds;
    Console.WriteLine($"table_rows={store.Count("accepted")} lineage_rows={store.Count("lineage")}");
    Console.WriteLine($"seconds_read={readSeconds:F2} seconds_validate_store={storeSeconds:F2} seconds_total={seconds:F2} " +
                      $"messages_per_second={batch.Count / seconds:F0}");
    var export = Option("--export", "");
    if (export != "") store.ExportCsv(export);
    consumer.Close();
    return 0;
}

Console.Error.WriteLine(Usage);
return 2;

static string Tech(string line)
{
    var (e, _) = Contract.Parse(Encoding.UTF8.GetBytes(line));
    return e?.Tech ?? "unknown";
}
