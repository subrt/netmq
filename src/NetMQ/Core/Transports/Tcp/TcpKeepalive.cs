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
            try
            {
                if (options.TcpKeepaliveIdle != -1)
                    socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime, options.TcpKeepaliveIdle / 1000);
                if (options.TcpKeepaliveIntvl != -1)
                    socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval, options.TcpKeepaliveIntvl / 1000);
                if (options.TcpKeepaliveCnt != -1)
                    socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveRetryCount, options.TcpKeepaliveCnt);
            }
            catch (SocketException ex) when (ex.SocketErrorCode == SocketError.ProtocolOption)
            {
                if (!OperatingSystem.IsWindows())
                    throw;

                // Windows before 10 version 1709 (Windows Server 2016 included) has no TCP_KEEPIDLE and
                // TCP_KEEPINTVL, and before version 1703 no TCP_KEEPCNT. Set the idle time and the interval
                // the way every Windows accepts, as the .NET Framework build does.
                SetKeepaliveValues(socket, options);
            }
#else
            SetKeepaliveValues(socket, options);
#endif
        }

#if NET
        [SupportedOSPlatform("windows")]
#endif
        private static void SetKeepaliveValues(AsyncSocket socket, Options options)
        {
            if (options.TcpKeepaliveIdle == -1 || options.TcpKeepaliveIntvl == -1)
                return;

            // Write the TCP keep-alive options to a byte-array, to feed to the IOControl method..
            var bytes = new ByteArraySegment(new byte[12]);

            Endianness endian = BitConverter.IsLittleEndian ? Endianness.Little : Endianness.Big;

            bytes.PutInteger(endian, options.TcpKeepalive, 0);
            bytes.PutInteger(endian, options.TcpKeepaliveIdle, 4);
            bytes.PutInteger(endian, options.TcpKeepaliveIntvl, 8);

            socket.IOControl(IOControlCode.KeepAliveValues, (byte[])bytes, null);
        }
    }
}
