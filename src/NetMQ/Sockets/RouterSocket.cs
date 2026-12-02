using NetMQ.Core;

namespace NetMQ.Sockets
{
    /// <summary>
    /// Router socket, the first message is always the identity of the sender
    /// </summary>
    public class RouterSocket : NetMQSocket
    {
        /// <summary>
        /// Create a new RouterSocket and attach socket to zero or more endpoints.
        /// </summary>
        /// <param name="connectionString">List of NetMQ endpoints, separated by commas and prefixed by '@' (to bind the socket) or '>' (to connect the socket).
        /// Default action is bind (if endpoint doesn't start with '@' or '>')</param>
        /// <example><code>var socket = new RouterSocket(">tcp://127.0.0.1:5555,>tcp://127.0.0.1:55556");</code></example>
        public RouterSocket(string? connectionString = null) : base(ZmqSocketType.Router, connectionString, DefaultAction.Bind)
        {
        }

        /// <summary>
        /// Create a new RouterSocket based upon the given SocketBase.
        /// </summary>
        /// <param name="socketHandle">the SocketBase to create the new socket from</param>
        internal RouterSocket(SocketBase socketHandle) : base(socketHandle)
        {
        }

        /// <summary>
        /// The address of the peer whose message this socket received last, as that message's connection shows it
        /// ("address:port", e.g. "192.0.2.7:51234" or "[2001:db8::7]:51234"); null before the first message and for an
        /// inproc peer (NetMQ's ipc runs over loopback TCP: its peers show as 127.0.0.1:port).
        /// </summary>
        /// <remarks>
        /// It changes when the routing-id frame of the next message is received, and it is the connection that
        /// delivered that message: a routing id does not tell it, since a peer chooses its own and, with
        /// <see cref="SocketOptions.RouterHandover"/>, can take over one that another peer is using.
        /// Read it on the thread that receives, like every other socket call.
        /// </remarks>
        public string? LastPeerAddress
        {
            get
            {
                SocketHandle.CheckDisposed();
                return ((Core.Patterns.Router)SocketHandle).LastPeerAddress;
            }
        }
    }
}
