using System;

namespace NetMQ
{
    /// <summary>
    /// This enum-type specifies socket transport events (TCP and IPC only).
    /// </summary>
    [Flags]
    public enum SocketEvents
    {
        /// <summary>
        /// Socket got connected
        /// </summary>
        Connected = 1,
        
        /// <summary>
        /// Connect delayed
        /// </summary>
        ConnectDelayed = 2,
        
        /// <summary>
        /// Connect Retried
        /// </summary>
        ConnectRetried = 4,

        /// <summary>
        /// Socket is listening
        /// </summary>
        Listening = 8,
        
        /// <summary>
        /// Socket bind failed
        /// </summary>
        BindFailed = 16,

        /// <summary>
        /// Peer is accepted
        /// </summary>
        Accepted = 32,
        
        /// <summary>
        /// Accept failed
        /// </summary>
        AcceptFailed = 64,

        /// <summary>
        /// Socket is closed
        /// </summary>
        Closed = 128,
        
        /// <summary>
        /// Failed to close socket
        /// </summary>
        CloseFailed = 256,
        
        /// <summary>
        /// Socket disconnected
        /// </summary>
        Disconnected = 512,

        /// <summary>
        /// A connection ended before its ZMTP handshake completed: the peer sent no valid greeting, failed the security
        /// mechanism (a CURVE peer without the server's key, for example), or closed or reset the connection first.
        /// The event carries the peer's address. libzmq's ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL.
        /// </summary>
        HandshakeFailed = 2048,

        /// <summary>
        /// A connection completed its ZMTP handshake. The event carries the peer's address and, on a socket that
        /// receives routing ids (ROUTER), the peer's routing id. libzmq's ZMQ_EVENT_HANDSHAKE_SUCCEEDED.
        /// </summary>
        HandshakeSucceeded = 4096,

        /// <summary>
        /// Listen to all events
        /// </summary>
        All = Connected | ConnectDelayed |
              ConnectRetried | Listening |
              BindFailed | Accepted |
              AcceptFailed | Closed |
              CloseFailed | Disconnected |
              HandshakeFailed | HandshakeSucceeded
    }
}