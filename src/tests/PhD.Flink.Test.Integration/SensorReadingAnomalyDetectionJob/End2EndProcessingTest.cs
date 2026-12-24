namespace PhD.Flink.Test.Integration.SensorReadingAnomalyDetectionJob;

using Confluent.Kafka;
using org.romanmoravskyi.phd.avro.input;
using PhD.Flink.Test.Common;
using PhD.Flink.Test.Common.Serialization;
using System.Diagnostics;

public class End2EndProcessingTest
{
    private const string GrafanaUrlTemplate = "http://localhost:3000/d/ad796t5/flink-metrics?orgId=1&from={0}&to={1}&timezone=browser&refresh=5s";

    private ProducerConfig producerConfig;

    [SetUp]
    public void Setup()
    {
        producerConfig = new ProducerConfig
        {
            BootstrapServers = "localhost:9092"
        };
    }

    [Test]
    public async Task SensorReading_AnomalyDetected_E2E_Test()
    {
        using var producer = new ProducerBuilder<string, SensorReadingRawData>(producerConfig)
            .SetValueSerializer(new AvroSerializer<SensorReadingRawData>())
            .Build();

        var sensorId = "SENSOR12345678";

        // Produce regular value
        await producer.ProduceAsync(Constants.Kafka.RawSensorReadingInputTopic, new Message<string, SensorReadingRawData>
        {
            Key = sensorId,
            Value = new SensorReadingRawData
            {
                sensorId = sensorId,
                timestamp = GetCurrentTimestampUtc(),
                value = 10
            }
        });
        // Produce regular value
        await producer.ProduceAsync(Constants.Kafka.RawSensorReadingInputTopic, new Message<string, SensorReadingRawData>
        {
            Key = sensorId,
            Value = new SensorReadingRawData
            {
                sensorId = sensorId,
                timestamp = GetCurrentTimestampUtc(),
                value = 10
            }
        });
        // Produce regular value
        await producer.ProduceAsync(Constants.Kafka.RawSensorReadingInputTopic, new Message<string, SensorReadingRawData>
        {
            Key = sensorId,
            Value = new SensorReadingRawData
            {
                sensorId = sensorId,
                timestamp = GetCurrentTimestampUtc(),
                value = 10
            }
        });
        // Produce anomaly
        await producer.ProduceAsync(Constants.Kafka.RawSensorReadingInputTopic, new Message<string, SensorReadingRawData>
        {
            Key = sensorId,
            Value = new SensorReadingRawData
            {
                sensorId = sensorId,
                timestamp = GetCurrentTimestampUtc(),
                value = int.MaxValue
            }
        });
    }

    [Test]
    [TestCase(5000, 15000, 3, 1, 0.3)]
    [TestCase(5000, 15000, 15, 5, 0.3)]
    [TestCase(5000, 15000, 30, 10, 0.3)]
    public async Task Steady_Run_Constant_Rate_With_AnomalyBurst(int sensorCount, int targetMessagesPerSecond, int totalMinutes, int anomalyStartOffsetMinutes, double anomalyShare)
    {
        var totalDuration = TimeSpan.FromMinutes(totalMinutes);
        var anomalyStartOffset = TimeSpan.FromMinutes(anomalyStartOffsetMinutes);

        var tickInterval = TimeSpan.FromSeconds((double)sensorCount / targetMessagesPerSecond);

        if (tickInterval <= TimeSpan.Zero)
        {
            tickInterval = TimeSpan.FromMilliseconds(1); // safety floor
        }

        using var cts = new CancellationTokenSource(totalDuration);
        var sw = Stopwatch.StartNew();

        using var producer = new ProducerBuilder<string, SensorReadingRawData>(producerConfig)
            .SetValueSerializer(new AvroSerializer<SensorReadingRawData>())
            .Build();

        // Stable ids for even partition spread
        string runId = DateTime.UtcNow.ToString("yyyyMMdd'T'HHmmss'Z'");
        var sensors = Enumerable.Range(0, sensorCount)
            .Select(i => $"SENSOR{i:00000000}#{runId}")
            .ToArray();

        int anomalyCount = (int)Math.Floor(sensorCount * anomalyShare);
        var anomalySet = new HashSet<int>(Enumerable.Range(0, anomalyCount));

        TestContext.WriteLine(
            $"RunId={runId}, sensors={sensorCount}, totalDuration={totalDuration}, targetRPS={targetMessagesPerSecond}, tick={tickInterval.TotalMilliseconds:N2} ms, anomalies={anomalyCount} (start @ {anomalyStartOffset})");

        var start = DateTime.UtcNow;
        DateTime end = default;
        TestContext.WriteLine($"Start: {start}");

        var produceTask = Task.Run(async () =>
        {
            long tickStartTicks, nowTicks;
            var freq = (double)Stopwatch.Frequency;

            int baseIdx = 0;
            while (!cts.IsCancellationRequested)
            {
                tickStartTicks = Stopwatch.GetTimestamp();

                bool emitAnomalies = sw.Elapsed >= anomalyStartOffset;

                // One event per sensor per tick -> aggregate RPS ~= sensorCount / tickInterval
                for (int i = 0; i < sensors.Length; i++)
                {
                    int idx = (baseIdx + i) % sensors.Length;
                    string sid = sensors[idx];

                    int value = 10;
                    if (emitAnomalies && anomalySet.Contains(idx))
                    {
                        // A tall spike, far above the threshold of the detector
                        value = int.MaxValue;
                    }

                    producer.Produce(Constants.Kafka.RawSensorReadingInputTopic, new Message<string, SensorReadingRawData>
                    {
                        Key = sid,
                        Value = new SensorReadingRawData
                        {
                            sensorId = sid,
                            timestamp = GetCurrentTimestampUtc(),
                            value = value
                        }
                    });
                }
                baseIdx = (baseIdx + sensors.Length) % sensors.Length;

                // Pace to the tick interval
                nowTicks = Stopwatch.GetTimestamp();
                var elapsed = TimeSpan.FromSeconds((nowTicks - tickStartTicks) / freq);
                var sleep = tickInterval - elapsed;
                if (sleep > TimeSpan.Zero)
                {
                    try { await Task.Delay(sleep, cts.Token); } catch { /* canceled */ }
                }
            }
        }, cts.Token);

        try
        {
            await Task.Delay(totalDuration, cts.Token);
        }
        catch (TaskCanceledException)
        {
            Assert.Pass("Run completed");
        }
        finally
        {
            cts.Cancel();
            try { await produceTask; } catch { /* ignore */ }
            producer.Flush(TimeSpan.FromSeconds(30));
            TestContext.WriteLine($"RunId={runId}  TotalElapsed={sw.Elapsed}");

            end = DateTime.UtcNow;
            TestContext.WriteLine($"End: {end}");

            TestContext.WriteLine(GetGrafanaDashboardUrl(start, end));
            if (totalMinutes >= 30)
            {
                TestContext.WriteLine(GetGrafanaDashboardUrl(start.AddMinutes(-5), end));
            }
        }
    }

    private static string GetGrafanaDashboardUrl(DateTime start, DateTime end)
    {
        return string.Format(GrafanaUrlTemplate, start.ToString("yyyy-MM-ddTHH:mm:ss.fffZ"), end.ToString("yyyy-MM-ddTHH:mm:ss.fffZ"));
    }

    private static long GetCurrentTimestampUtc()
    {
        return (long)(DateTime.UtcNow - DateTime.UnixEpoch).TotalMilliseconds;
    }
}
