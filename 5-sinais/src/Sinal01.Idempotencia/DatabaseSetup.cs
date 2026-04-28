using Npgsql;

namespace Sinal01.Idempotencia;

public class DatabaseSetup
{
    private readonly string _connectionString;

    public DatabaseSetup(IConfiguration config)
    {
        _connectionString = config.GetConnectionString("Postgres")
            ?? "Host=localhost;Port=5432;Database=sinais;Username=postgres;Password=postgres";
    }

    public async Task InitializeAsync()
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync();

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE IF NOT EXISTS processed_messages (
                message_id TEXT PRIMARY KEY,
                processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );

            CREATE TABLE IF NOT EXISTS orders_naive (
                id SERIAL PRIMARY KEY,
                order_id TEXT NOT NULL,
                customer_name TEXT NOT NULL,
                amount DECIMAL NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );

            CREATE TABLE IF NOT EXISTS orders_idempotent (
                id SERIAL PRIMARY KEY,
                order_id TEXT NOT NULL,
                customer_name TEXT NOT NULL,
                amount DECIMAL NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
        """;
        await cmd.ExecuteNonQueryAsync();
    }

    public NpgsqlConnection CreateConnection() => new(_connectionString);
}
