using SensorIngestionService.Consumer;
using SensorIngestionService.Core;
using SensorIngestionService.Domain;

Console.WriteLine("=============================================================");
Console.WriteLine("SensorProcessor - Error Handling Scenarios");
Console.WriteLine("=============================================================\n");

var config = new SensorProcessorConfig
{
    BatchSize = 5,
    BatchTimeout = TimeSpan.FromSeconds(2)
};

Console.WriteLine("\n-------------------------------------------------------------");
Console.WriteLine("Scenario 1: Normal Success - All messages processed correctly");
Console.WriteLine("-------------------------------------------------------------\n");
await RunScenario(
    messageCount: 15,
    destination: new MockDataDestination(),
    config: config);

Console.WriteLine("\n-------------------------------------------------------------");
Console.WriteLine("Scenario 2: Validation Error - Data is malformed");
Console.WriteLine("           Messages are NACK'd without requeue (won't retry)");
Console.WriteLine("           Processing stops (error thrown)");
Console.WriteLine("-------------------------------------------------------------\n");
await RunScenario(
    messageCount: 10,
    destination: new FailingValidationDataDestination(),
    config: config,
    expectError: true,
    throwOnError: true);

Console.WriteLine("\n-------------------------------------------------------------");
Console.WriteLine("Scenario 3: Transient Error - Network/DB timeout");
Console.WriteLine("           Messages are NACK'd with requeue (will retry)");
Console.WriteLine("           Processing stops (error thrown)");
Console.WriteLine("-------------------------------------------------------------\n");
await RunScenario(
    messageCount: 10,
    destination: new FailingTransientDataDestination(),
    config: config,
    expectError: true,
    throwOnError: true);

Console.WriteLine("\n=============================================================");
Console.WriteLine("All scenarios completed!");
Console.WriteLine("=============================================================\n");

async Task RunScenario(
    int messageCount,
    IDataDestination destination,
    SensorProcessorConfig config,
    bool expectError = false,
    bool throwOnError = false)
{
    var messageSource = new MockMessageSource(totalMessages: messageCount);
    var processor = new SensorProcessor(messageSource, destination, config, throwOnError);

    try
    {
        await processor.ProcessAsync();
        if (!expectError)
        {
            Console.WriteLine("\nScenario completed successfully!");
        }
        else
        {
            Console.WriteLine("\nWarning: Expected error but processing completed without throwing");
        }
    }
    catch (DataValidationException ex)
    {
        if (expectError)
        {
            Console.WriteLine($"\nDataValidationException caught (as expected):");
            Console.WriteLine($"   {ex.Message}");
        }
        else
        {
            Console.WriteLine($"\nUnexpected DataValidationException: {ex.Message}");
        }
    }
    catch (TransientWriteException ex)
    {
        if (expectError)
        {
            Console.WriteLine($"\nTransientWriteException caught (as expected):");
            Console.WriteLine($"   {ex.Message}");
        }
        else
        {
            Console.WriteLine($"\nUnexpected TransientWriteException: {ex.Message}");
        }
    }
    catch (Exception ex)
    {
        if (expectError)
        {
            Console.WriteLine($"\n{ex.GetType().Name} caught (as expected):");
            Console.WriteLine($"   {ex.Message}");
            if (ex.InnerException != null)
            {
                Console.WriteLine($"   Inner: {ex.InnerException.GetType().Name}: {ex.InnerException.Message}");
            }
        }
        else
        {
            Console.WriteLine($"\nUnexpected {ex.GetType().Name}: {ex.Message}");
        }
    }
}
