using Grpc.Core;
using IoT.Monitor.Grpc;
using Npgsql;

namespace Monitor.GrpcService.Services;

public sealed class SensorMonitorService(NpgsqlDataSource db) : SensorMonitor.SensorMonitorBase
{
    public override async Task<ReadingReply> ProcessReading(ReadingRequest request, ServerCallContext context)
    {
        await using var sensorCmd = db.CreateCommand(
            "SELECT name, threshold FROM sensors WHERE id = $1");
        sensorCmd.Parameters.AddWithValue(request.SensorId);

        await using var sensorReader = await sensorCmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await sensorReader.ReadAsync(context.CancellationToken))
        {
            throw new RpcException(new Status(StatusCode.NotFound, $"Không tìm thấy cảm biến {request.SensorId}"));
        }

        var sensorName = sensorReader.GetString(0);
        var threshold = sensorReader.GetDouble(1);
        await sensorReader.CloseAsync();

        var isAlert = request.Value > threshold;
        var measuredAt = DateTime.TryParse(request.MeasuredAt, out var dt) ? dt.ToUniversalTime() : DateTime.UtcNow;

        await using var insertCmd = db.CreateCommand(
            """
            INSERT INTO readings (sensor_id, value, threshold, is_alert, measured_at)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """);
        insertCmd.Parameters.AddWithValue(request.SensorId);
        insertCmd.Parameters.AddWithValue(request.Value);
        insertCmd.Parameters.AddWithValue(threshold);
        insertCmd.Parameters.AddWithValue(isAlert);
        insertCmd.Parameters.AddWithValue(measuredAt);

        var readingId = (int)(await insertCmd.ExecuteScalarAsync(context.CancellationToken) ?? 0);

        var statusMsg = isAlert
            ? $"CẢNH BÁO: {sensorName} ({request.SensorId}) vượt ngưỡng ({request.Value} > {threshold})"
            : "Bình thường";

        return new ReadingReply
        {
            ReadingId = readingId,
            IsAlert = isAlert,
            Threshold = threshold,
            StatusMessage = statusMsg
        };
    }
}
