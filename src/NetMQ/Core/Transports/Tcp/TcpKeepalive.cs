using System;
using System.Net.Sockets;
#if NET
using System.Runtime.Versioning;
#endif
using AsyncIO;

namespace NetMQ.Core.Transports.Tcp
{
    /// <summary>
    /// Applies a socket's TCP keep-alive options to a TCP connection.
    /// </summary>
    internal static class TcpKeepalive
    {
#if NET
        // Whether this Windows rejected the per-option keep-alive timing, or the probe count, once already.
        private static volatile bool s_timingOptionsRejected;
        private static volatile bool s_countOptionRejected;

#endif
        /// <summary>
        /// Set the TCP keep-alive options to the given connection, unless the TCP keep-alive option is -1 (no change).
        /// </summary>
        /// <param name="socket">the connected or accepted socket</param>
        /// <param name="options">the options of the NetMQ socket that owns the connection</param>
        public static void Apply(AsyncSocket socket, Options options)
        {
            if (options.TcpKeepalive == -1)
                return;

            socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, options.TcpKeepalive);

#if NET
            if (!s_timingOptionsRejected)
            {
                try
                {
                    if (options.TcpKeepaliveIdle != -1)
                        socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime, ToWholeSeconds(options.TcpKeepaliveIdle));
                    if (options.TcpKeepaliveIntvl != -1)
                        socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval, ToWholeSeconds(options.TcpKeepaliveIntvl));
                }
                catch (SocketException ex) when (ex.SocketErrorCode == SocketError.ProtocolOption && OperatingSystem.IsWindows())
                {
                    // Windows before 10 version 1709 (Windows Server 2016 included) has no TCP_KEEPIDLE and
                    // TCP_KEEPINTVL. Remember it, so that later connections do not throw too.
                    s_timingOptionsRejected = true;
                }
            }

            // Set the idle time and the interval the way every Windows accepts, as the .NET Framework and
            // .NET Standard builds do.
            if (s_timingOptionsRejected && OperatingSystem.IsWindows())
                SetKeepaliveValues(socket, options);

            if (options.TcpKeepaliveCnt != -1 && !s_countOptionRejected)
            {
                try
                {
                    socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveRetryCount, options.TcpKeepaliveCnt);
                }
                catch (SocketException ex) when (ex.SocketErrorCode == SocketError.ProtocolOption && OperatingSystem.IsWindows())
                {
                    // Windows before 10 version 1703 has no TCP_KEEPCNT either, and SIO_KEEPALIVE_VALS has no
                    // count: such a Windows sends its fixed number of probes.
                    s_countOptionRejected = true;
                }
            }
#else
            SetKeepaliveValues(socket, options);
#endif
        }

#if NET
        /// <summary>
        /// The options hold milliseconds; TCP_KEEPIDLE and TCP_KEEPINTVL take whole seconds, and reject 0. Round up,
        /// so that a value under a second is one second rather than an error.
        /// </summary>
        private static int ToWholeSeconds(int milliseconds) => Math.Max(1, (int)((milliseconds + 999L) / 1000));

        [SupportedOSPlatform("windows")]
#endif
        private static void SetKeepaliveValues(AsyncSocket socket, Options options)
        {
            if (options.TcpKeepaliveIdle == -1 || options.TcpKeepaliveIntvl == -1)
                return;

            // Write the TCP keep-alive options to a byte-array, to feed to the IOControl method.
            var bytes = new ByteArraySegment(new byte[12]);

            Endianness endian = BitConverter.IsLittleEndian ? Endianness.Little : Endianness.Big;

            bytes.PutInteger(endian, options.TcpKeepalive, 0);
            bytes.PutInteger(endian, options.TcpKeepaliveIdle, 4);
            bytes.PutInteger(endian, options.TcpKeepaliveIntvl, 8);

            socket.IOControl(IOControlCode.KeepAliveValues, (byte[])bytes, null);
        }
    }
}
