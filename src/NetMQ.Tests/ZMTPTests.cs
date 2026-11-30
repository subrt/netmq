using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using NetMQ.Monitoring;
using NetMQ.Sockets;
using Xunit;

#if NETFRAMEWORK
using ZeroMQ;
#endif

// ReSharper disable AccessToDisposedClosure
// ReSharper disable ExceptionNotDocumented

namespace NetMQ.Tests
{
    public class ZMTPTests : IClassFixture<CleanupAfterFixture>
    {
        public ZMTPTests() => NetMQConfig.Cleanup();

        private byte[] ReadRawXBytes(Socket raw, int toRead)
        {
            var bytes = new byte[toRead];
            int read = raw.Receive(bytes);

            while (read < toRead)
                read += raw.Receive(bytes, read, toRead - read, SocketFlags.None);

            return bytes;
        }
        
        [Fact]
        public void V2Test()
        {
            using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            using var socket = new DealerSocket();

            int port = socket.BindRandomPort("tcp://*");
            raw.Connect("127.0.0.1", port);

            // preamble
            ReadRawXBytes(raw, 10);

            raw.Send(new byte[] { 0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0x7f, 1, 5 }); // Signature
            raw.Send(new byte[] { 0, 0 }); // Empty Identity
            raw.Send(new byte[] { 0, 1, 5 }); // One byte message

            // Receive rest of the greeting
            var signature = ReadRawXBytes(raw, 2);
            Assert.Equal(new byte[] { 3, 5 }, signature);

            // Receive the identity
            var identity = ReadRawXBytes(raw, 2);
            Assert.Equal(new byte[] { 0, 0 }, identity);

            // Receiving msg send by the raw
            var msg = socket.ReceiveFrameBytes();
            Assert.Equal(new byte[] { 5 }, msg);

            // Sending msg from socket to raw
            socket.SendFrame(new byte[] { 6 });
            msg = ReadRawXBytes(raw, 3);
            Assert.Equal(new byte[] { 0, 1, 6 }, msg);
        }

        [Fact]
        public void PeerThatDoesNotCompleteTheHandshakeIsDisconnected()
        {
            using var socket = new DealerSocket();
            Assert.Equal(TimeSpan.FromSeconds(30), socket.Options.HandshakeInterval);
            socket.Options.HandshakeInterval = TimeSpan.FromMilliseconds(200);
            int port = socket.BindRandomPort("tcp://127.0.0.1");

            using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            raw.Connect(IPAddress.Loopback, port);
            raw.ReceiveTimeout = 5000;

            // The peer reads the socket's greeting and sends nothing.
            var buffer = new byte[64];
            int read;
            try
            {
                while ((read = raw.Receive(buffer)) > 0)
                {
                }
            }
            catch (SocketException ex) when (ex.SocketErrorCode == SocketError.ConnectionReset)
            {
                read = 0;
            }

            Assert.Equal(0, read);
        }

        [Fact]
        public void PeerThatStallsTheSecurityHandshakeIsDisconnected()
        {
            using var socket = new DealerSocket();
            socket.Options.HandshakeInterval = TimeSpan.FromMilliseconds(200);
            int port = socket.BindRandomPort("tcp://127.0.0.1");

            using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            raw.Connect(IPAddress.Loopback, port);
            raw.Send(new byte[64]
            {
                0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0x7f, 3, 0, (byte) 'N', (byte) 'U', (byte) 'L', (byte) 'L',
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
            }); // V3 Greeting, and then no READY
            raw.ReceiveTimeout = 5000;

            var buffer = new byte[256];
            int read;
            try
            {
                while ((read = raw.Receive(buffer)) > 0)
                {
                }
            }
            catch (SocketException ex) when (ex.SocketErrorCode == SocketError.ConnectionReset)
            {
                read = 0;
            }

            Assert.Equal(0, read);
        }

        [Fact]
        public void HandshakeIntervalDoesNotEndACompletedConnection()
        {
            // An interval a loopback handshake fits into even on a slow machine, and a wait well past it.
            using var server = new DealerSocket();
            using var client = new DealerSocket();
            server.Options.HandshakeInterval = TimeSpan.FromSeconds(1);
            client.Options.HandshakeInterval = TimeSpan.FromSeconds(1);
            server.Monitor("inproc://handshake-interval-monitor", SocketEvents.Disconnected);
            using var monitor = new PairSocket();
            monitor.Connect("inproc://handshake-interval-monitor");
            int port = server.BindRandomPort("tcp://127.0.0.1");
            client.Connect($"tcp://127.0.0.1:{port}");

            client.SendFrame("Hello");
            Assert.Equal("Hello", server.ReceiveFrameString());

            Thread.Sleep(2000);

            // The connection outlived the interval: no disconnect, and it still carries messages.
            Assert.False(monitor.TryReceiveFrameBytes(TimeSpan.FromMilliseconds(100), out _));
            client.SendFrame("Again");
            Assert.True(server.TryReceiveFrameString(TimeSpan.FromSeconds(2), out var again));
            Assert.Equal("Again", again);
        }

        [Fact]
        public void HandshakeIntervalDoesNotEndACompletedV2Connection()
        {
            using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            using var socket = new DealerSocket();
            socket.Options.HandshakeInterval = TimeSpan.FromSeconds(1);

            int port = socket.BindRandomPort("tcp://127.0.0.1");
            raw.Connect(IPAddress.Loopback, port);

            ReadRawXBytes(raw, 10); // preamble
            raw.Send(new byte[] { 0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0x7f, 1, 5 }); // Signature
            raw.Send(new byte[] { 0, 0 }); // Empty Identity
            ReadRawXBytes(raw, 4); // rest of the greeting and the identity

            Thread.Sleep(2000);

            // A connection closed by the engine reads as 0 bytes or a reset here.
            Assert.True(socket.TrySendFrame(TimeSpan.FromSeconds(2), new byte[] { 6 }));
            raw.ReceiveTimeout = 2000;
            var message = new byte[3];
            int read = 0;
            while (read < message.Length)
            {
                int n = raw.Receive(message, read, message.Length - read, SocketFlags.None);
                Assert.True(n > 0, "the connection was closed");
                read += n;
            }
            Assert.Equal(new byte[] { 0, 1, 6 }, message);
        }

        [Fact]
        public void HeartbeatEnabled()
        {
            using (var sub = new SubscriberSocket())
            using (var pub = new PublisherSocket())
            {
                sub.Options.HeartbeatInterval = TimeSpan.FromMilliseconds(10);
                sub.Options.HeartbeatTimeout = TimeSpan.FromMilliseconds(1);

                int port = pub.BindRandomPort("tcp://*");
                sub.Connect($"tcp://localhost:{port}");

                Thread.Sleep(3000);
            }
        }

        [Fact]
        public void V3Test()
        {
            using (var raw = new StreamSocket())
            using (var socket = new DealerSocket())
            {
                int port = raw.BindRandomPort("tcp://*");
                socket.Options.HeartbeatInterval = TimeSpan.FromMilliseconds(100);
                socket.Connect($"tcp://localhost:{port}");

                var routingId = raw.ReceiveFrameBytes();
                var preamble = raw.ReceiveFrameBytes();
                Assert.Equal(10, preamble.Length);

                raw.SendMoreFrame(routingId).SendFrame(
                    new byte[64]
                    {
                        0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0x7f, 3, 0, (byte) 'N', (byte) 'U', (byte) 'L', (byte) 'L',
                        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
                    }); // V3 Greeting
                raw.SendMoreFrame(routingId).SendFrame(
                    new byte[43]
                    {
                        4, 41,
                        5, (byte) 'R', (byte) 'E', (byte) 'A', (byte) 'D', (byte) 'Y',
                        11, (byte) 'S', (byte) 'o', (byte) 'c', (byte) 'k', (byte) 'e', (byte) 't', (byte) '-',
                        (byte) 'T', (byte) 'y', (byte) 'p', (byte) 'e',
                        0, 0, 0, 6, (byte) 'D', (byte) 'E', (byte) 'A', (byte) 'L', (byte) 'E', (byte) 'R',
                        8, (byte) 'I', (byte) 'd', (byte) 'e', (byte) 'n', (byte) 't', (byte) 'i', (byte) 't',
                        (byte) 'y',
                        0, 0, 0, 0
                    }); // Ready Command

                int read = 0;
                while (read < 64 + 43 - 10)
                {
                    raw.SkipFrame(); // RoutingId
                    var bytes = raw.ReceiveFrameBytes();
                    read += bytes.Length;
                }

                raw.SendMoreFrame(routingId).SendFrame(new byte[] { 0, 1, 5 }); // One byte message

                // Receiving msg send by the raw
                var msg = socket.ReceiveFrameBytes();
                Assert.Equal(new byte[] { 5 }, msg);

                // Sending msg from socket to raw
                socket.SendFrame(new byte[] { 6 });
                raw.SkipFrame(); // RoutingId
                msg = raw.ReceiveFrameBytes();
                Assert.Equal(new byte[] { 0, 1, 6 }, msg);

                // Sending ping message
                raw.SendMoreFrame(routingId).SendFrame(new byte[11]
                    { 4, 9, 4, (byte) 'P', (byte) 'I', (byte) 'N', (byte) 'G', 0, 0, (byte) 'H', (byte) 'I' });

                // Receive pong
                raw.SkipFrame(); // RoutingId
                var ping = raw.ReceiveFrameBytes();
                Assert.Equal(
                    new byte[9] { 4, 7, 4, (byte) 'P', (byte) 'O', (byte) 'N', (byte) 'G', (byte) 'H', (byte) 'I' },
                    ping);

                // We should receive ping now
                raw.SkipFrame();
                ping = raw.ReceiveFrameBytes();
                Assert.Equal(new byte[9] { 4, 7, 4, (byte) 'P', (byte) 'I', (byte) 'N', (byte) 'G', 0, 0 }, ping);
            }
        }

#if NETFRAMEWORK
        [Fact]
        public void WithLibzmq()
        {
            using (var socket = new DealerSocket())
            using (var ctx = new ZContext())
            using (var zmq = ZSocket.Create(ctx, ZSocketType.DEALER))
            {
                // Find a free port dynamically to avoid AddressAlreadyInUseException
                int port;
                using (var temp = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))
                {
                    temp.Bind(new IPEndPoint(IPAddress.Loopback, 0));
                    port = ((IPEndPoint)temp.LocalEndPoint).Port;
                }

                zmq.Bind($"tcp://127.0.0.1:{port}");
                socket.Connect($"tcp://127.0.0.1:{port}");

                zmq.SendBytes(Encoding.ASCII.GetBytes("Hello"), 0, 5);
                var hello = socket.ReceiveFrameString();
                Assert.Equal("Hello", hello);

                socket.SendFrame("Hello");
                var frame = zmq.ReceiveFrame();
                Assert.Equal("Hello", frame.ReadString());
            }
        }

#endif
    }
}