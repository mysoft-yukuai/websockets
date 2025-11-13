using System.Collections.Generic;
using System.Threading.Tasks;

namespace Mysoft.WebSockets
{
    public interface IWebSocketDispatchMessage<THub> where THub : WsHub
    {
        Task SendAllAsync<T>(T message);

        Task SendConnectionAsync<T>(string connectionId, T message);

        Task SendGroupAsync<T>(string groupName, T message);

        Task SendUserAsync<T>(string userId, T message);

        Task SendConnectionsAsync<T>(IReadOnlyList<string> connectionIds, T message);

        Task SendGroupsAsync<T>(IReadOnlyList<string> groupNames, T message);

        Task SendUsersAsync<T>(IReadOnlyList<string> userIds, T message);
    }
}
