using NetMQ.Core.Transports;

namespace NetMQ.Core
{
    /// <summary>
    /// The peer of a connection whose handshake ended, carried by the HandshakeFailed and HandshakeSucceeded
    /// monitor events: its address ("ip:port"), on a socket that receives routing ids the routing id it announced,
    /// and why a handshake failed.
    /// </summary>
    internal sealed class MonitorPeer
    {
        public MonitorPeer(string? remoteAddress, byte[]? routingId, ErrorCode reason)
        {
            // Each part travels behind a length byte: an IP endpoint is shorter, and a routing id longer than 255 bytes
            // fails the handshake (Mechanism.ParseMetadata).
            RemoteAddress = remoteAddress is { Length: <= 255 } ? remoteAddress : null;
            RoutingId = routingId is { Length: <= 255 } ? routingId : null;
            Reason = reason;
        }

        public string? RemoteAddress { get; }

        public byte[]? RoutingId { get; }

        public ErrorCode Reason { get; }

        public int Size => 1 + (RemoteAddress?.Length ?? 0) + 1 + (RoutingId?.Length ?? 0) + 4;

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
                pos += RoutingId.Length;
            }

            buffer.PutInteger(Endianness.Little, (int)Reason, pos);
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
                pos += routingIdLength;
            }

            var reason = (ErrorCode)data.GetInteger(Endianness.Little, pos);
            return new MonitorPeer(address, routingId, reason);
        }
    }
}
