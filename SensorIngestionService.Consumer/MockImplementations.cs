using SensorIngestionService.Core;
using SensorIngestionService.Domain;

namespace SensorIngestionService.Consumer;

public class MockMessageSource : IMessageSource
{
    private int _messageCount = 0;
    private readonly int _totalMessages;
    private readonly Random _random = new();

    public MockMessageSource(int totalMessages = 50)
    {
        _totalMessages = totalMessages;
    }

    public async Task<Message<SensorData>?> ReceiveAsync(
        CancellationToken cancellationToken)
    {
        if (_messageCount >= _totalMessages)
        {
            return null;
        }

        await Task.Delay(100, cancellationToken);

        _messageCount++;

        var sensorId = $"SENSOR-{(_messageCount % 5) + 1}";
        var value = _random.NextDouble() * 100;
        var timestamp = DateTime.UtcNow;

        var data = new SensorData(
            SensorId: sensorId,
            Value: value,
            Timestamp: timestamp);
        return new MockMessage(data);
    }
}

public class MockMessage : Message<SensorData>
{
    public MockMessage(SensorData data) : base(data)
    {
    }

    public override async Task AckAsync()
    {
        await Task.CompletedTask;
        Console.WriteLine($"ACK: {Data.SensorId} = {Data.Value:F2} at {Data.Timestamp:O}");
    }

    public override async Task NackAsync(bool requeue)
    {
        await Task.CompletedTask;
        Console.WriteLine($"NACK (requeue={requeue}): {Data.SensorId}");
    }
}

public class MockDataDestination : IDataDestination
{
    public async Task WriteBatchAsync(
        IEnumerable<SensorData> payload,
        CancellationToken cancellationToken)
    {
        var sensorDataList = payload.ToList();

        Console.WriteLine($"\nWriting batch of {sensorDataList.Count} items (deduplicated by SensorId):");
        foreach (var data in sensorDataList)
        {
            Console.WriteLine($"   {data.SensorId}: {data.Value:F2}");
        }

        await Task.CompletedTask;
    }
}

public class FailingValidationDataDestination : IDataDestination
{
    public async Task WriteBatchAsync(
        IEnumerable<SensorData> payload,
        CancellationToken cancellationToken)
    {
        var sensorDataList = payload.ToList();

        Console.WriteLine($"\nAttempting to write batch of {sensorDataList.Count} items...");
        await Task.Delay(100, cancellationToken);

        throw new DataValidationException("Validation failed: Invalid sensor readings detected");
    }
}

public class FailingTransientDataDestination : IDataDestination
{
    private int _attemptCount = 0;

    public async Task WriteBatchAsync(
        IEnumerable<SensorData> payload,
        CancellationToken cancellationToken)
    {
        _attemptCount++;
        var sensorDataList = payload.ToList();

        Console.WriteLine($"\nAttempting to write batch of {sensorDataList.Count} items (attempt {_attemptCount})...");
        await Task.Delay(100, cancellationToken);

        throw new TransientWriteException($"Transient error: Database connection timeout (attempt {_attemptCount})");
    }
}

public class RetryableDataDestination : IDataDestination
{
    private int _attemptCount = 0;

    public async Task WriteBatchAsync(
        IEnumerable<SensorData> payload,
        CancellationToken cancellationToken)
    {
        _attemptCount++;
        var sensorDataList = payload.ToList();

        Console.WriteLine($"\nAttempting to write batch of {sensorDataList.Count} items (attempt {_attemptCount})...");
        await Task.Delay(100, cancellationToken);

        if (_attemptCount == 1)
        {
            throw new TransientWriteException("Transient error: Database connection timeout");
        }

        Console.WriteLine($"Successfully wrote {sensorDataList.Count} items");
    }
}
