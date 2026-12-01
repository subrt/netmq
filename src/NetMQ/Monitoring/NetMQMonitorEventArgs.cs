using System;
using AsyncIO;

namespace NetMQ.Monitoring
{
    /// <summary>
    /// Base class for all event arguments raised by <see cref="NetMQMonitor"/>.
    /// </summary>
    public abstract class NetMQMonitorEventArgs : EventArgs
    {
        /// <summary>
        /// Create a new NetMQMonitorEventArgs that contains the given monitor and address.
        /// </summary>
        /// <param name="monitor">The <see cref="NetMQMonitor"/> that raised this event.</param>
        /// <param name="address">The address of the event.</param>
        /// <param name="socketEvent">The type of socket event that occurred.</param>
        protected NetMQMonitorEventArgs(NetMQMonitor monitor, string address, SocketEvents socketEvent)
        {
            Monitor = monitor;
            Address = address;
            SocketEvent = socketEvent;
        }

        /// <summary>
        /// Gets the <see cref="NetMQMonitor"/> that raised this event.
        /// </summary>
        public NetMQMonitor Monitor { get; }

        /// <summary>
        /// Gets the address of the event.
        /// </summary>
        public string Address { get; }

        /// <summary>
        /// Gets the type of socket event that occurred.
        /// </summary>
        public SocketEvents SocketEvent { get; }
    }

    /// <summary>
    /// A subclass of <see cref="NetMQMonitorEventArgs"/> that also holds a socket.
    /// </summary>
    public class NetMQMonitorSocketEventArgs : NetMQMonitorEventArgs
    {
        /// <summary>
        /// Create a new NetMQMonitorSocketEventArgs that contains the given monitor, address, and socket.
        /// </summary>
        /// <param name="monitor">The <see cref="NetMQMonitor"/> that raised this event.</param>
        /// <param name="address">The address of the event.</param>
        /// <param name="socketEvent">The type of socket event that occurred.</param>
        /// <param name="socket">The socket upon which this event occurred.</param>
        public NetMQMonitorSocketEventArgs(NetMQMonitor monitor, string address, AsyncSocket? socket, SocketEvents socketEvent)
            : base(monitor, address, socketEvent)
        {
            Socket = socket;
        }

        /// <summary>
        /// Gets the socket upon which this event occurred.
        /// </summary>
        public AsyncSocket? Socket { get; }
    }

    /// <summary>
    /// A subclass of <see cref="NetMQMonitorEventArgs"/> raised when a connection's ZMTP handshake ended: it holds the
    /// peer's address, on a socket that receives routing ids (ROUTER) the routing id the peer announced, and why a
    /// handshake failed.
    /// </summary>
    public class NetMQMonitorHandshakeEventArgs : NetMQMonitorEventArgs
    {
        /// <summary>
        /// Create a new NetMQMonitorHandshakeEventArgs.
        /// </summary>
        /// <param name="monitor">The <see cref="NetMQMonitor"/> that raised this event.</param>
        /// <param name="address">The address of the event (the socket's endpoint).</param>
        /// <param name="remoteAddress">The peer's address, "ip:port", or null if it was not known.</param>
        /// <param name="routingId">The routing id the peer announced, or null.</param>
        /// <param name="errorCode">Why the handshake failed; 0 when it succeeded.</param>
        /// <param name="socketEvent">The type of socket event that occurred.</param>
        public NetMQMonitorHandshakeEventArgs(NetMQMonitor monitor, string address, string? remoteAddress, byte[]? routingId, ErrorCode errorCode, SocketEvents socketEvent)
            : base(monitor, address, socketEvent)
        {
            RemoteAddress = remoteAddress;
            RoutingId = routingId;
            ErrorCode = errorCode;
        }

        /// <summary>
        /// Gets the peer's address, "ip:port", or null if it was not known.
        /// </summary>
        public string? RemoteAddress { get; }

        /// <summary>
        /// Gets the routing id the peer announced in its handshake, on a socket that receives routing ids (ROUTER) after
        /// a successful handshake; otherwise null. The ROUTER routes the peer under it unless it was empty (the ROUTER
        /// generates one) or another connection holds it and the socket does not hand routing ids over.
        /// </summary>
        public byte[]? RoutingId { get; }

        /// <summary>
        /// Gets why the handshake failed: <see cref="NetMQ.ErrorCode.ProtocolNotSupported"/> (the peer was refused),
        /// <see cref="NetMQ.ErrorCode.ConnectionReset"/> (the connection closed, reset or failed first) or
        /// <see cref="NetMQ.ErrorCode.TimedOut"/> (the handshake timed out); 0 for a successful handshake.
        /// </summary>
        public ErrorCode ErrorCode { get; }
    }

    /// <summary>
    /// A subclass of <see cref="NetMQMonitorEventArgs"/> that also holds an error code.
    /// </summary>
    public class NetMQMonitorErrorEventArgs : NetMQMonitorEventArgs
    {
        /// <summary>
        /// Create a new NetMQMonitorErrorEventArgs that contains the given monitor, address, and error-code.
        /// </summary>
        /// <param name="monitor">The <see cref="NetMQMonitor"/> that raised this event.</param>
        /// <param name="address">The address of the event.</param>
        /// <param name="socketEvent">The type of socket event that occurred.</param>
        /// <param name="errorCode">The error code associated with this event.</param>
        public NetMQMonitorErrorEventArgs(NetMQMonitor monitor, string address, ErrorCode errorCode, SocketEvents socketEvent)
            : base(monitor, address, socketEvent)
        {
            ErrorCode = errorCode;
        }

        /// <summary>
        /// Gets the error code associated with this event.
        /// </summary>
        public ErrorCode ErrorCode { get; }
    }

    /// <summary>
    /// A subclass of <see cref="NetMQMonitorEventArgs"/> that also holds an interval.
    /// </summary>
    public class NetMQMonitorIntervalEventArgs : NetMQMonitorEventArgs
    {
        /// <summary>
        /// Create a new NetMQMonitorIntervalEventArgs containing the given NetMQMonitor, address, and interval.
        /// </summary>
        /// <param name="monitor">the NetMQMonitor</param>
        /// <param name="address">The a string denoting the address</param>
        /// <param name="interval">The interval, in milliseconds.</param>
        /// <param name="socketEvent">The type of socket event that occurred.</param>
        public NetMQMonitorIntervalEventArgs(NetMQMonitor monitor, string address, int interval, SocketEvents socketEvent)
            : base(monitor, address, socketEvent)
        {
            Interval = interval;
        }

        /// <summary>
        /// Gets the interval, in milliseconds.
        /// </summary>
        public int Interval { get; }
    }
}
