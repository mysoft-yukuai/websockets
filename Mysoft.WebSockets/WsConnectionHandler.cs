using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.DependencyInjection;
using System;
using System.Buffers;
using System.Text;
using System.Threading.Tasks;

namespace Mysoft.WebSockets
{
    internal class WsConnectionHandler<THub> : ConnectionHandler where THub : WsHub
    {
        private readonly RedisWsSessionManager<THub> _sessionManager;
        private readonly IServiceScopeFactory _scopeFactory;
        public WsConnectionHandler(RedisWsSessionManager<THub> sessionManager, IServiceScopeFactory scopeFactory)
        {
            _sessionManager = sessionManager;
            _scopeFactory = scopeFactory;
        }

        public override async Task OnConnectedAsync(ConnectionContext connection)
        {
            var connectionContext = new WsConnectionContext(connection);
            try
            {
                await _sessionManager.OnConnectedAsync(connectionContext);
                await RunHubAsync(connectionContext);
            }
            finally
            {
                await _sessionManager.OnDisconnectedAsync(connectionContext);
            }
        }

        private async Task RunHubAsync(WsConnectionContext connection)
        {
            await using var scope = _scopeFactory.CreateAsyncScope();
            var hub = scope.ServiceProvider.GetRequiredService<THub>();
            hub.Context = connection;
            hub.Group = new GroupManager<THub>(_sessionManager);
            hub.Client = new SingleClientProxy<THub>(_sessionManager);

            await hub.OnConnectedAsync();

            try
            {
                await DispatchMessagesAsync(connection, hub.OnReceiveMessageAsync);
            }
            finally
            {
                await hub.OnDisconnectedAsync();
            }
        }

        private static async Task DispatchMessagesAsync(WsConnectionContext connection, Func<string, Task> onReceiveMessageAsync)
        {
            while (true)
            {
                var result = await connection.ReadAsync();
                var buffer = result.Buffer;

                connection.UpdateLastActivity();
                try
                {
                    if (result.IsCanceled)
                    {
                        break;
                    }

                    if (!buffer.IsEmpty)
                    {
                        var message = Encoding.UTF8.GetString(buffer.ToArray());

                        if (message == "ping")
                            await connection.WriteAsync("pong");
                        else
                            await onReceiveMessageAsync(message);
                    }

                    if (result.IsCompleted)
                    {
                        break;
                    }
                }
                finally
                {
                    connection.Input.AdvanceTo(buffer.End);
                }
            }
        }
    }
}