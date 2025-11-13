using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using StackExchange.Redis;
using System;
using System.Linq;

namespace Mysoft.WebSockets
{
    public static class DependencyInjectionExtensions
    {
        public static IServiceCollection AddWebsocket(this IServiceCollection services, Func<IServiceProvider, IConnectionMultiplexer> configuration)
        {
            services.AddConnections();
            services.TryAddSingleton(typeof(RedisWsSessionManager<>));
            services.TryAddSingleton(typeof(IWebSocketDispatchMessage<>), typeof(RedisWsSessionManager<>));
            services.TryAddSingleton(typeof(WsConnectionHandler<>));
            services.TryAddSingleton(sp => configuration(sp));

            var hubs = AppDomain.CurrentDomain.GetAssemblies()
                .SelectMany(s => s.GetTypes())
                .Where(s => !s.IsAbstract && s.IsPublic && s.IsAssignableTo(typeof(WsHub)));

            foreach (var hub in hubs)
            {
                services.TryAddScoped(hub);
            }
            return services;
        }
    }
}
