using NetMQ.Core.Transports;

namespace NetMQ.Core
{
    /// <summary>
    /// The peer of a connection whose handshake ended, carried by the HandshakeFailed and HandshakeSucceeded
    /// monitor events: its address ("ip:port") and, on a socket that receives routing ids, its routing id.
    /// </summary>
    internal sealed class MonitorPeer
    {
        public MonitorPeer(string? remoteAddress, byte[]? routingId)
        {
            // Each part travels behind a length byte; neither an IP endpoint nor a ZMTP routing id exceeds 255.
            RemoteAddress = remoteAddress is { Length: <= 255 } ? remoteAddress : null;
            RoutingId = routingId is { Length: <= 255 } ? routingId : null;
        }

        public string? RemoteAddress { get; }

        public byte[]? RoutingId { get; }

        public int Size => 1 + (RemoteAddress?.Length ?? 0) + 1 + (RoutingId?.Length ?? 0);

        public void Write(ByteArraySegment buffer, int pos)
        {
            buffer[pos++] = (byte)(RemoteAddress?.Length ?? 0);
            if (RemoteAddress != null)
            {
                buffer.PutString(RemoteAddress, pos);
                pos += RemoteAddress.Length;
            }

            buffer[pos++] = (byte)(RoutingId?.Length ?? 0);
            if (RoutingId != null)
            {
                for (int i = 0; i < RoutingId.Length; i++)
                    buffer[pos + i] = RoutingId[i];
            }
        }

        public static MonitorPeer Read(ByteArraySegment data, int pos)
        {
            int addressLength = data[pos++];
            string? address = addressLength == 0 ? null : data.GetString(addressLength, pos);
            pos += addressLength;

            int routingIdLength = data[pos++];
            byte[]? routingId = null;
            if (routingIdLength > 0)
            {
                routingId = new byte[routingIdLength];
                for (int i = 0; i < routingIdLength; i++)
                    routingId[i] = data[pos + i];
            }

            return new MonitorPeer(address, routingId);
        }
    }
}
