using SensorIngestionService.Domain;

namespace SensorIngestionService.Core;

public interface IDataDestination
{
    /// <exception cref="DataValidationException" />
    /// <exception cref="DbUpdateException" />
    Task WriteBatchAsync(
        IEnumerable<SensorData> payload,
        CancellationToken cancellationToken);
}
