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
        /// A connection ended before its ZMTP handshake completed. The event carries the peer's address and why:
        /// <see cref="ErrorCode.ProtocolNotSupported"/> when the peer was refused (no valid greeting, a mechanism
        /// mismatch, a failed security handshake — a CURVE peer without the server's key, for example),
        /// <see cref="ErrorCode.ConnectionReset"/> when the connection closed, reset or failed first — which a peer
        /// can choose, by closing its connection — and <see cref="ErrorCode.TimedOut"/> when the handshake took
        /// longer than <see cref="SocketOptions.HandshakeInterval"/>. libzmq's ZMQ_EVENT_HANDSHAKE_FAILED_*.
        /// </summary>
        HandshakeFailed = 2048,

        /// <summary>
        /// A connection completed its ZMTP handshake (a ZMTP 1.0 or 2.0 peer, which has none, once it is accepted —
        /// unauthenticated; bytes that do not start like a ZMTP 3 greeting count as such a peer).
        /// The event carries the peer's address and, on a socket that receives routing ids (ROUTER), the routing id the
        /// peer announced in its handshake — null if it announced none; the ROUTER may still route it under another
        /// (one it generates, or none for a duplicate without handover). libzmq's ZMQ_EVENT_HANDSHAKE_SUCCEEDED.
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