using System;
using System.Threading;
using System.Threading.Tasks;

namespace Mysoft.WebSockets
{
    public abstract class WsHub : IDisposable
    {
        private readonly PeriodicTimer _heartbeatTimer = new(TimeSpan.FromSeconds(5));

        public WsHub()
        {
            _ = HeartBeat();
        }

        private async Task HeartBeat()
        {
            while (await _heartbeatTimer.WaitForNextTickAsync())
            {
                if (Context != null)
                {
                    var cutoff = DateTimeOffset.Now.ToUnixTimeMilliseconds() - (long)TimeSpan.FromMinutes(30).TotalMilliseconds;

                    if (Context.LastActivity < cutoff)
                    {
                        Context.AbortConnection();
                        await OnDisconnectedAsync();
                    }
                }
            }
        }

        public WsConnectionContext Context { get; internal set; } = default!;
        internal IGroupManager Group { get; set; } = default!;
        internal IClientProxy Client { get; set; } = default!;

        public virtual Task OnConnectedAsync()
        {
            return Task.CompletedTask;
        }

        public virtual Task OnReceiveMessageAsync(string message)
        {
            return Task.CompletedTask;
        }

        public virtual Task OnDisconnectedAsync()
        {
            return Task.CompletedTask;
        }

        protected Task AddToGroupAsync(string groupName)
        {
            return Group.AddToGroupAsync(groupName, Context);
        }

        protected Task RemoveFromGroupAsync(string groupName)
        {
            return Group.RemoveFromGroupAsync(groupName, Context);
        }

        protected Task SendAsync<T>(T message)
        {
            return Client.SendAsync(Context.ConnectionId, message);
        }

        public void Dispose()
        {
            _heartbeatTimer.Dispose();
            GC.SuppressFinalize(this);
        }
    }
}
