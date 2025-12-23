namespace SensorIngestionService.Domain;

public record SensorData(
    string SensorId,
    double Value,
    DateTime Timestamp);
