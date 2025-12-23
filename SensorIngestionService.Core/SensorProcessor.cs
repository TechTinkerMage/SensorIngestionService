using SensorIngestionService.Domain;

namespace SensorIngestionService.Core;

public class SensorProcessor
{
    private readonly IMessageSource _messageSource;
    private readonly IDataDestination _dataDestination;
    private readonly SensorProcessorConfig _config;
    private readonly bool _throwOnError;

    public SensorProcessor(
        IMessageSource messageSource,
        IDataDestination dataDestination,
        SensorProcessorConfig? config = null,
        bool throwOnError = false)
    {
        _messageSource = messageSource ?? throw new ArgumentNullException(nameof(messageSource));
        _dataDestination = dataDestination ?? throw new ArgumentNullException(nameof(dataDestination));
        _config = config ?? new SensorProcessorConfig();
        _config.Validate();
        _throwOnError = throwOnError;
    }

    public async Task ProcessAsync(CancellationToken cancellationToken = default)
    {
        var batch = new List<(Message<SensorData> message, SensorData data)>();
        var batchStartTime = DateTime.UtcNow;

        while (!cancellationToken.IsCancellationRequested)
        {
            var elapsedSinceBatchStart = DateTime.UtcNow - batchStartTime;
            var remainingTimeout = _config.BatchTimeout - elapsedSinceBatchStart;

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            if (remainingTimeout > TimeSpan.Zero)
            {
                timeoutCts.CancelAfter(remainingTimeout);
            }

            Message<SensorData>? message = null;

            try
            {
                message = await _messageSource.ReceiveAsync(timeoutCts.Token);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                if (batch.Count > 0)
                {
                    await FlushBatchAsync(
                        batch: batch,
                        cancellationToken: cancellationToken);
                    batch.Clear();
                    batchStartTime = DateTime.UtcNow;
                }
                continue;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                if (batch.Count > 0)
                {
                    await NackBatchAsync(
                        messages: batch.Select(x => x.message),
                        requeue: true);
                }
                throw;
            }

            if (message == null)
            {
                if (batch.Count > 0)
                {
                    await FlushBatchAsync(
                        batch: batch,
                        cancellationToken: cancellationToken);
                }
                break;
            }

            batch.Add((message, message.Data));

            if (batch.Count >= _config.BatchSize)
            {
                await FlushBatchAsync(
                    batch: batch,
                    cancellationToken: cancellationToken);
                batch.Clear();
                batchStartTime = DateTime.UtcNow;
            }
        }
    }

    private async Task FlushBatchAsync(
        List<(Message<SensorData> message, SensorData data)> batch,
        CancellationToken cancellationToken)
    {
        if (batch.Count == 0)
            return;

        var dataToWrite = batch
            .GroupBy(x => x.data.SensorId)
            .Select(g => g.MaxBy(x => x.data.Timestamp)!)
            .Select(x => x.data);

        var allMessages = batch.Select(x => x.message);

        try
        {
            await _dataDestination.WriteBatchAsync(
                payload: dataToWrite,
                cancellationToken: cancellationToken);

            foreach (var msg in allMessages)
            {
                await msg.AckAsync();
            }
        }
        catch (DataValidationException)
        {
            await NackBatchAsync(
                messages: allMessages,
                requeue: false);
            if (_throwOnError)
                throw;
        }
        catch (TransientWriteException)
        {
            await NackBatchAsync(
                messages: allMessages,
                requeue: true);
            if (_throwOnError)
                throw;
        }
        catch (Exception)
        {
            await NackBatchAsync(
                messages: allMessages,
                requeue: true);
            throw;
        }
    }

    private async Task NackBatchAsync(
        IEnumerable<Message<SensorData>> messages,
        bool requeue)
    {
        foreach (var msg in messages)
        {
            await msg.NackAsync(requeue);
        }
    }
}
