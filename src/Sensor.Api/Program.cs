using Grpc.Core;
using Grpc.Net.Client;
using IoT.Monitor.Grpc;
using Microsoft.AspNetCore.SignalR;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);

var connString = builder.Configuration.GetConnectionString("Postgres")
    ?? "Host=localhost;Port=5432;Database=iot_monitoring;Username=iot_user;Password=iot_password";
var grpcUrl = builder.Configuration["GrpcServices:MonitorUrl"] ?? "http://localhost:5101";

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connString));
builder.Services.AddSingleton(_ => GrpcChannel.ForAddress(grpcUrl));
builder.Services.AddSingleton(sp => new SensorMonitor.SensorMonitorClient(sp.GetRequiredService<GrpcChannel>()));
builder.Services.AddSignalR();

var app = builder.Build();

app.MapPost("/sensors", async (CreateSensorDto dto, NpgsqlDataSource db) =>
{
    if (string.IsNullOrWhiteSpace(dto.Id) || string.IsNullOrWhiteSpace(dto.Name))
        return Results.BadRequest(new { error = "Thiếu mã hoặc tên cảm biến." });

    await using var cmd = db.CreateCommand(
        "INSERT INTO sensors (id, name, type, threshold) VALUES ($1, $2, $3, $4) RETURNING id, name, type, threshold");
    cmd.Parameters.AddWithValue(dto.Id.Trim());
    cmd.Parameters.AddWithValue(dto.Name.Trim());
    cmd.Parameters.AddWithValue(dto.Type?.Trim() ?? "temperature");
    cmd.Parameters.AddWithValue(dto.Threshold);

    await using var reader = await cmd.ExecuteReaderAsync();
    await reader.ReadAsync();
    return Results.Created($"/sensors/{dto.Id}", new
    {
        id = reader.GetString(0),
        name = reader.GetString(1),
        type = reader.GetString(2),
        threshold = reader.GetDouble(3)
    });
});

app.MapGet("/sensors", async (NpgsqlDataSource db) =>
{
    var list = new List<object>();
    await using var cmd = db.CreateCommand("SELECT id, name, type, threshold FROM sensors");
    await using var reader = await cmd.ExecuteReaderAsync();
    while (await reader.ReadAsync())
    {
        list.Add(new
        {
            id = reader.GetString(0),
            name = reader.GetString(1),
            type = reader.GetString(2),
            threshold = reader.GetDouble(3)
        });
    }
    return Results.Ok(list);
});

app.MapPost("/sensors/{id}/readings", async (
    string id,
    SubmitReadingDto dto,
    SensorMonitor.SensorMonitorClient grpcClient,
    IHubContext<AlertHub> hubContext,
    CancellationToken ct) =>
{
    try
    {
        var reply = await grpcClient.ProcessReadingAsync(
            new ReadingRequest
            {
                SensorId = id,
                Value = dto.Value,
                MeasuredAt = (dto.MeasuredAt ?? DateTimeOffset.UtcNow).ToString("O")
            },
            deadline: DateTime.UtcNow.AddSeconds(5),
            cancellationToken: ct);

        if (reply.IsAlert)
        {
            await hubContext.Clients.All.SendAsync("ReceiveSensorAlert", new
            {
                sensorId = id,
                value = dto.Value,
                threshold = reply.Threshold,
                message = reply.StatusMessage
            }, ct);
        }

        return Results.Ok(reply);
    }
    catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
    {
        return Results.NotFound(new { error = ex.Status.Detail });
    }
});

app.MapHub<AlertHub>("/hubs/alerts");

app.Run();

sealed class AlertHub : Hub { }
record CreateSensorDto(string Id, string Name, string Type, double Threshold);
record SubmitReadingDto(double Value, DateTimeOffset? MeasuredAt);
