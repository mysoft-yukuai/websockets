using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;

namespace Mysoft.WebSockets
{
    internal class RedisWsSessionManager<THub> : IWebSocketDispatchMessage<THub>, IDisposable where THub : WsHub
    {
        private readonly WsConnectionStore _connections = new();        
        private readonly RedisChannels _channels = new(typeof(THub).FullName!);
        private readonly RedisSubscriptionManager _groups = new();
        private readonly RedisSubscriptionManager _users = new();
        private readonly ISubscriber _bus;
        private readonly JsonSerializerOptions _options;

        public RedisWsSessionManager(IConnectionMultiplexer conn, IOptions<JsonOptions> options)
        {
            _bus = conn.GetSubscriber();
            _options = options.Value.JsonSerializerOptions;

            _ = SubscribeToAll();
        }

        public virtual async Task OnConnectedAsync(WsConnectionContext connection)
        {
            var feature = new RedisFeature();
            connection.Features.Set<IRedisFeature>(feature);

            _connections.Add(connection);

            var userTask = Task.CompletedTask;
            var connectionTask = SubscribeToConnection(connection);

            if (!string.IsNullOrEmpty(connection.UserIdentifier))
            {
                userTask = SubscribeToUser(connection);
            }

            await Task.WhenAll(connectionTask, userTask);
        }

        public virtual Task OnDisconnectedAsync(WsConnectionContext connection)
        {
            _connections.Remove(connection);

            var connectionChannel = _channels.Connection(connection.ConnectionId);
            var tasks = new List<Task>
            {
                _bus.UnsubscribeAsync(RedisChannel.Literal(connectionChannel))
            };

            var feature = connection.Features.Get<IRedisFeature>()!;
            var groupNames = feature.Groups;

            if (groupNames != null)
            {
                // Copy the groups to an array here because they get removed from this collection
                // in RemoveFromGroupAsync
                foreach (var group in groupNames)
                {
                    // Use RemoveGroupAsyncCore because the connection is local and we don't want to
                    // accidentally go to other servers with our remove request.
                    tasks.Add(RemoveFromGroupAsync(group, connection));
                }
            }

            if (!string.IsNullOrEmpty(connection.UserIdentifier))
            {
                tasks.Add(RemoveUserAsync(connection));
            }

            return Task.WhenAll(tasks);
        }

        public virtual Task AddToGroupAsync(string groupName, WsConnectionContext connection)
        {
            ArgumentNullException.ThrowIfNull(groupName);

            var feature = connection.Features.Get<IRedisFeature>()!;
            var groupNames = feature.Groups;

            lock (groupNames)
            {
                // Connection already in group
                if (!groupNames.Add(groupName))
                {
                    return Task.CompletedTask;
                }
            }

            return SubscribeToGroupAsync(groupName, connection);
        }

        public virtual async Task RemoveFromGroupAsync(string groupName, WsConnectionContext connection)
        {
            ArgumentNullException.ThrowIfNull(groupName);

            var groupChannel = _channels.Group(groupName);

            await _groups.RemoveSubscriptionAsync(groupChannel, connection, this, static (manager, channelName) =>
            {
                return manager._bus.UnsubscribeAsync(RedisChannel.Literal(channelName));
            });

            var feature = connection.Features.Get<IRedisFeature>()!;
            var groupNames = feature.Groups;
            if (groupNames != null)
            {
                lock (groupNames)
                {
                    groupNames.Remove(groupName);
                }
            }
        }

        public virtual Task SendAllAsync<T>(T message)
        {
            return PublishAsync(_channels.All, message);
        }

        public virtual Task SendConnectionAsync<T>(string connectionId, T message)
        {
            ArgumentNullException.ThrowIfNull(connectionId);

            // If the connection is local we can skip sending the message through the bus since we require sticky connections.
            // This also saves serializing and deserializing the message!
            var connection = _connections[connectionId];
            if (connection != null)
            {
                var msg = message is string m ? m : JsonSerializer.Serialize(message, _options);
                return connection.WriteAsync(msg);
            }

            return PublishAsync(_channels.Connection(connectionId), message);
        }

        public virtual Task SendGroupAsync<T>(string groupName, T message)
        {
            ArgumentNullException.ThrowIfNull(groupName);

            return PublishAsync(_channels.Group(groupName), message);
        }

        public virtual Task SendUserAsync<T>(string userId, T message)
        {
            return PublishAsync(_channels.User(userId), message);
        }

        public virtual Task SendConnectionsAsync<T>(IReadOnlyList<string> connectionIds, T message)
        {
            ArgumentNullException.ThrowIfNull(connectionIds);

            var publishTasks = new List<Task>(connectionIds.Count);

            foreach (var connectionId in connectionIds)
            {
                publishTasks.Add(PublishAsync(_channels.Connection(connectionId), message));
            }

            return Task.WhenAll(publishTasks);
        }

        public virtual Task SendGroupsAsync<T>(IReadOnlyList<string> groupNames, T message)
        {
            ArgumentNullException.ThrowIfNull(groupNames);
            var publishTasks = new List<Task>(groupNames.Count);

            foreach (var groupName in groupNames)
            {
                if (!string.IsNullOrEmpty(groupName))
                {
                    publishTasks.Add(PublishAsync(_channels.Group(groupName), message));
                }
            }

            return Task.WhenAll(publishTasks);
        }

        public virtual Task SendUsersAsync<T>(IReadOnlyList<string> userIds, T message)
        {
            if (userIds.Count > 0)
            {
                var publishTasks = new List<Task>(userIds.Count);
                foreach (var userId in userIds)
                {
                    if (!string.IsNullOrEmpty(userId))
                    {
                        publishTasks.Add(PublishAsync(_channels.User(userId), message));
                    }
                }

                return Task.WhenAll(publishTasks);
            }

            return Task.CompletedTask;
        }

        private async Task<long> PublishAsync<T>(string channel, T message)
        {
            var msg = message is string m ? m : JsonSerializer.Serialize(message, _options);
            return await _bus.PublishAsync(RedisChannel.Literal(channel), msg);
        }

        private Task RemoveUserAsync(WsConnectionContext connection)
        {
            var userChannel = _channels.User(connection.UserIdentifier!);

            return _users.RemoveSubscriptionAsync(userChannel, connection, this, static (manager, channelName) =>
            {
                return manager._bus.UnsubscribeAsync(RedisChannel.Literal(channelName));
            });
        }

        private async Task SubscribeToAll()
        {
            var channel = await _bus.SubscribeAsync(RedisChannel.Literal(_channels.All));
            channel.OnMessage(async channelMessage =>
            {
                var tasks = new List<Task>(_connections.Count);

                foreach (var connection in _connections)
                {
                    var msg = channelMessage.Message.IsNullOrEmpty ? channelMessage.Message.ToString() : string.Empty;
                    tasks.Add(connection.WriteAsync(msg));
                }

                await Task.WhenAll(tasks);
            });
        }

        private async Task SubscribeToConnection(WsConnectionContext connection)
        {
            var connectionChannel = _channels.Connection(connection.ConnectionId);

            var channel = await _bus.SubscribeAsync(RedisChannel.Literal(connectionChannel));
            channel.OnMessage(async channelMessage =>
            {
                var msg = channelMessage.Message.IsNullOrEmpty ? string.Empty : channelMessage.Message.ToString();
                await connection.WriteAsync(msg);
            });
        }

        private Task SubscribeToUser(WsConnectionContext connection)
        {
            var userChannel = _channels.User(connection.UserIdentifier!);

            return _users.AddSubscriptionAsync(userChannel, connection, async (channelName, subscriptions) =>
            {
                var channel = await _bus!.SubscribeAsync(RedisChannel.Literal(channelName));
                channel.OnMessage(async channelMessage =>
                {
                    var msg = channelMessage.Message.IsNullOrEmpty ? string.Empty : channelMessage.Message.ToString();
                    var tasks = new List<Task>(subscriptions.Count);
                    foreach (var userConnection in subscriptions)
                    {
                        tasks.Add(userConnection.WriteAsync(msg));
                    }

                    await Task.WhenAll(tasks);
                });
            });
        }

        private Task SubscribeToGroupAsync(string groupName, WsConnectionContext connection)
        {
            var groupChannel = _channels.Group(groupName);

            return _groups.AddSubscriptionAsync(groupChannel, connection, async (channelName, subscriptions) =>
            {
                var channel = await _bus.SubscribeAsync(RedisChannel.Literal(channelName));
                channel.OnMessage(async (channelMessage) =>
                {
                    var msg = channelMessage.Message.IsNullOrEmpty ? string.Empty : channelMessage.Message.ToString();
                    var tasks = new List<Task>(subscriptions.Count);
                    foreach (var groupConnection in subscriptions)
                    {
                        tasks.Add(groupConnection.WriteAsync(msg));
                    }

                    await Task.WhenAll(tasks);
                });
            });
        }

        public void Dispose()
        {
            GC.SuppressFinalize(this);
            _bus.UnsubscribeAll();
        }

        private interface IRedisFeature
        {
            HashSet<string> Groups { get; }
        }

        private sealed class RedisFeature : IRedisFeature
        {
            public HashSet<string> Groups { get; } = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        }
    }

    internal enum GroupAction : byte
    {
        // These numbers are used by the protocol, do not change them and always use explicit assignment
        // when adding new items to this enum. 0 is intentionally omitted
        Add = 1,
        Remove = 2,
    }
}