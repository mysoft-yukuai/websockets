using System.Threading.Tasks;

namespace Mysoft.WebSockets
{
    public interface IGroupManager
    {
        Task AddToGroupAsync(string groupName, WsConnectionContext connection);

        Task RemoveFromGroupAsync(string groupName, WsConnectionContext connection);
    }

    internal sealed class GroupManager<THub> : IGroupManager where THub : WsHub
    {
        private readonly RedisWsSessionManager<THub> _manager;
        public GroupManager(RedisWsSessionManager<THub> manager)
        {
            _manager = manager;
        }

        public Task AddToGroupAsync(string groupName, WsConnectionContext connection)
        {
            return _manager.AddToGroupAsync(groupName, connection);
        }

        public Task RemoveFromGroupAsync(string groupName, WsConnectionContext connection)
        {
            return _manager.RemoveFromGroupAsync(groupName, connection);
        }
    }
}
