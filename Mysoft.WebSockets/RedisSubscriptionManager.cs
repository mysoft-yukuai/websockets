using System;
using System.Collections.Concurrent;
using System.Threading.Tasks;

namespace Mysoft.WebSockets
{
    internal sealed class RedisSubscriptionManager
    {
        private readonly ConcurrentDictionary<string, WsConnectionStore> _subscriptions = new(StringComparer.Ordinal);

        public async Task AddSubscriptionAsync(string id, WsConnectionContext connection, Func<string, WsConnectionStore, Task> subscribeMethod)
        {
            var subscription = _subscriptions.GetOrAdd(id, _ => new WsConnectionStore());

            subscription.Add(connection);

            // Subscribe once
            if (subscription.Count == 1)
            {
                await subscribeMethod(id, subscription);
            }
        }

        public async Task RemoveSubscriptionAsync<T>(string id, WsConnectionContext connection, T state, Func<T, string, Task> unsubscribeMethod)
        {
            if (!_subscriptions.TryGetValue(id, out var subscription))
            {
                return;
            }

            subscription.Remove(connection);

            if (subscription.Count == 0)
            {
                _subscriptions.TryRemove(id, out _);
                await unsubscribeMethod(state, id);
            }
        }
    }
}