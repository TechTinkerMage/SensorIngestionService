namespace SensorIngestionService.Core;

public class SensorProcessorConfig
{
    public int BatchSize { get; set; } = 100;

    public TimeSpan BatchTimeout { get; set; } = TimeSpan.FromSeconds(5);

    public void Validate()
    {
        if (BatchSize <= 0)
        {
            throw new ArgumentException("BatchSize must be greater than 0", nameof(BatchSize));
        }

        if (BatchTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentException("BatchTimeout must be greater than zero", nameof(BatchTimeout));
        }
    }
}
