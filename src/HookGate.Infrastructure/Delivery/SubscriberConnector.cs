using System.Net;
using System.Net.Sockets;
using HookGate.Core.Delivery;

namespace HookGate.Infrastructure.Delivery;

// Resolves the subscriber's host when the connection is made and connects only to an address it has just checked.
// Checking the URL when the subscription is saved would not hold: the name can point elsewhere by delivery time.
internal sealed class SubscriberConnector(bool allowPrivateNetworks)
{
    public async ValueTask<Stream> ConnectAsync(SocketsHttpConnectionContext context, CancellationToken cancellationToken)
    {
        var endpoint = context.DnsEndPoint;
        var addresses = IPAddress.TryParse(endpoint.Host, out var literal)
            ? [literal]
            : await Dns.GetHostAddressesAsync(endpoint.Host, cancellationToken);

        var allowed = addresses.Where(address => allowPrivateNetworks || PublicAddress.IsPublic(address)).ToArray();
        if (allowed.Length == 0)
        {
            throw new SubscriberAddressRefusedException($"{endpoint.Host} resolves to no public address.");
        }

        SocketException? lastError = null;
        foreach (var address in allowed)
        {
            var socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            try
            {
                await socket.ConnectAsync(new IPEndPoint(address, endpoint.Port), cancellationToken);
                return new NetworkStream(socket, ownsSocket: true);
            }
            catch (SocketException exception)
            {
                socket.Dispose();
                lastError = exception;
            }
            catch
            {
                socket.Dispose();
                throw;
            }
        }

        throw lastError!;
    }
}
