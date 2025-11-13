using Microsoft.AspNetCore.SignalR;
using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;

namespace Mysoft.WebSockets
{
    public class WsConnectionStore
    {
        private readonly ConcurrentDictionary<string, WsConnectionContext> _connections = new(StringComparer.Ordinal);

        public WsConnectionContext? this[string connectionId]
        {
            get
            {
                _connections.TryGetValue(connectionId, out var connection);
                return connection;
            }
        }

        public int Count => _connections.Count;

        public void Add(WsConnectionContext connection)
        {
            _connections.TryAdd(connection.ConnectionId, connection);
        }

        public void Remove(WsConnectionContext connection)
        {
            _connections.TryRemove(connection.ConnectionId, out _);
        }

        public Enumerator GetEnumerator()
        {
            return new Enumerator(this);
        }

        public readonly struct Enumerator : IEnumerator<WsConnectionContext>
        {
            private readonly IEnumerator<KeyValuePair<string, WsConnectionContext>> _enumerator;

            /// <summary>
            /// Constructs the <see cref="Enumerator"/> over the <see cref="HubConnectionStore"/>.
            /// </summary>
            /// <param name="hubConnectionList">The store of connections to enumerate over.</param>
            public Enumerator(WsConnectionStore hubConnectionList)
            {
                _enumerator = hubConnectionList._connections.GetEnumerator();
            }

            /// <summary>
            /// The current connection the enumerator is on.
            /// </summary>
            public WsConnectionContext Current => _enumerator.Current.Value;

            object IEnumerator.Current => Current;

            /// <summary>
            /// Disposes the enumerator.
            /// </summary>
            public void Dispose() => _enumerator.Dispose();

            /// <summary>
            /// Moves the enumerator to the next value.
            /// </summary>
            /// <returns>True if there is another connection. False if there are no more connections.</returns>
            public bool MoveNext() => _enumerator.MoveNext();

            /// <summary>
            /// Resets the enumerator to the beginning.
            /// </summary>
            public void Reset() => _enumerator.Reset();
        }
    }
}
