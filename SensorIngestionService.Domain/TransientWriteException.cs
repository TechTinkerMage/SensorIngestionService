namespace SensorIngestionService.Domain;

public class TransientWriteException : Exception
{
    public TransientWriteException() { }

    public TransientWriteException(string message) : base(message) { }

    public TransientWriteException(string message, Exception innerException)
        : base(message, innerException) { }
}
