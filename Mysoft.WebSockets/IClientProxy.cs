using System.Threading.Tasks;

namespace Mysoft.WebSockets
{
    public interface IClientProxy
    {
        Task SendAsync<T>(string connectionId, T message);
    }

    internal sealed class SingleClientProxy<THub> : IClientProxy where THub : WsHub
    {
        private readonly RedisWsSessionManager<THub> _manager;
        public SingleClientProxy(RedisWsSessionManager<THub> manager)
        {
            _manager = manager;
        }

        public Task SendAsync<T>(string connectionId, T message)
        {
            return _manager.SendConnectionAsync(connectionId, message);
        }
    }
}
