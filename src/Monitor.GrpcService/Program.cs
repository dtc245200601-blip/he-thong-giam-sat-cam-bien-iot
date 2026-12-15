using Monitor.GrpcService.Services;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);

var connString = builder.Configuration.GetConnectionString("Postgres")
    ?? "Host=localhost;Port=5432;Database=iot_monitoring;Username=iot_user;Password=iot_password";

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connString));
builder.Services.AddGrpc();

var app = builder.Build();

app.MapGrpcService<SensorMonitorService>();
app.MapGet("/", () => "Monitor.GrpcService đang chạy trên HTTP/2.");

app.Run();
