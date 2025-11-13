using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Routing;
using System.Diagnostics.CodeAnalysis;

namespace Mysoft.WebSockets
{
    public static class EndpointRouteBuilderExtensions
    {
        public static IEndpointConventionBuilder UseWebsocket<THub>(this IEndpointRouteBuilder endpoints, string pattern = "/ws") where THub : WsHub
        {
            var conventionBuilder = endpoints.MapConnections(pattern, new(), c => c.UseConnectionHandler<WsConnectionHandler<THub>>());

            var attributes = typeof(THub).GetCustomAttributes(inherit: true);
            conventionBuilder.Add(e =>
            {
                foreach (var item in attributes)
                {
                    e.Metadata.Add(item);
                }
            });

            return conventionBuilder;
        }
    }
}
