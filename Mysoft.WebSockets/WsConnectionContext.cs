using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.AspNetCore.Http.Features;
using System;
using System.Collections.Generic;
using System.IO.Pipelines;
using System.Security.Claims;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Mysoft.WebSockets
{
    public class WsConnectionContext
    {
        private readonly ConnectionContext _connectionContext;
        private readonly CancellationTokenSource _connectionAbortedTokenSource;
        public WsConnectionContext(ConnectionContext connectionContext)
        {
            _connectionContext = connectionContext;
            _connectionAbortedTokenSource = CancellationTokenSource.CreateLinkedTokenSource(_connectionContext.ConnectionClosed);
        }
        private ClaimsPrincipal? _user;
        public virtual string ConnectionId => _connectionContext.ConnectionId;
        public virtual IFeatureCollection Features => _connectionContext.Features;
        public virtual IDictionary<object, object?> Items => _connectionContext.Items;
        internal PipeReader Input => _connectionContext.Transport.Input;
        internal PipeWriter Output => _connectionContext.Transport.Output;
        public string? UserIdentifier => User.FindFirst(ClaimTypes.NameIdentifier)?.Value;
        public virtual CancellationToken ConnectionAborted => _connectionAbortedTokenSource.Token;
        public long LastActivity { get; private set; } = DateTimeOffset.Now.ToUnixTimeMilliseconds();
        public void UpdateLastActivity() => LastActivity = DateTimeOffset.Now.ToUnixTimeMilliseconds();
        public virtual ClaimsPrincipal User
        {
            get
            {
                _user ??= Features.Get<IConnectionUserFeature>()?.User ?? new ClaimsPrincipal();
                return _user;
            }
        }

        public async Task WriteAsync(string message)
        {
            var bytes = Encoding.UTF8.GetBytes(message);
            await Output.WriteAsync(bytes, _connectionAbortedTokenSource.Token);
        }

        public async ValueTask<ReadResult> ReadAsync()
        {
            return await Input.ReadAsync(_connectionAbortedTokenSource.Token);
        }

        public void AbortConnection()
        {
            _connectionAbortedTokenSource.Cancel();
        }
    }
}
