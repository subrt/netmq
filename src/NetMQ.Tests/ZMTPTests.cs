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
        public void HandshakeCommandLargerThanTheLimitDisconnectsThePeer()
        {
            // A peer that holds no key announces a 256 MB command right after its greeting. The engine
            // used to allocate the announced size and wait for the bytes; it must refuse it instead.
            using var socket = new DealerSocket();
            socket.Options.CurveServer = true;
            socket.Options.CurveCertificate = new NetMQCertificate();
            int port = socket.BindRandomPort("tcp://127.0.0.1");

            using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            raw.Connect(IPAddress.Loopback, port);
            raw.Send(new byte[64]
            {
                0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0x7f, 3, 0, (byte) 'C', (byte) 'U', (byte) 'R', (byte) 'V',
                (byte) 'E', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
            }); // V3 Greeting
            ReadRawXBytes(raw, 64);

            raw.Send(new byte[] { 0x06, 0, 0, 0, 0, 0x10, 0, 0, 0 }); // a large command of 256 MB

            raw.ReceiveTimeout = 5000;
            int read;
            try
            {
                read = raw.Receive(new byte[16]);
            }
            catch (SocketException ex) when (ex.SocketErrorCode == SocketError.ConnectionReset)
            {
                read = 0;
            }

            Assert.Equal(0, read);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void MessageLargerThanTheHandshakeLimitPassesAfterTheHandshake(bool curve)
        {
            using var server = new DealerSocket();
            using var client = new DealerSocket();
            if (curve)
            {
                var serverPair = new NetMQCertificate();
                server.Options.CurveServer = true;
                server.Options.CurveCertificate = serverPair;
                client.Options.CurveServerKey = serverPair.PublicKey;
                client.Options.CurveCertificate = new NetMQCertificate();
            }
            int port = server.BindRandomPort("tcp://127.0.0.1");
            client.Connect($"tcp://127.0.0.1:{port}");

            var message = new byte[1024 * 1024];
            new Random(1).NextBytes(message);
            client.SendFrame(message);

            Assert.True(server.TryReceiveFrameBytes(TimeSpan.FromSeconds(5), out var received));
            Assert.Equal(message, received);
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
        public void MessageThatTakesLongerThanTheHeartbeatTimeoutToArriveIsReceived()
        {
            // A slow link: one message takes about a second to arrive, five heartbeat timeouts. The peer's
            // answer to a PING would be queued behind it, so the connection is alive only by the bytes arriving.
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            int port = ((IPEndPoint)listener.LocalEndpoint).Port;

            using var socket = new DealerSocket();
            socket.Options.HeartbeatInterval = TimeSpan.FromMilliseconds(100);
            socket.Options.HeartbeatTimeout = TimeSpan.FromMilliseconds(200);
            socket.Connect($"tcp://127.0.0.1:{port}");

            using var peer = listener.AcceptSocket();
            listener.Stop();
            peer.Send(new byte[64]
            {
                0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0x7f, 3, 0, (byte) 'N', (byte) 'U', (byte) 'L', (byte) 'L',
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
            }); // V3 Greeting
            peer.Send(new byte[43]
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

            const int size = 100_000;
            peer.Send(new byte[] { 0x02, 0, 0, 0, 0, 0, 0x01, 0x86, 0xa0 }); // a large message of 100 000 bytes
            var chunk = new byte[size / 20];
            for (int i = 0; i < 20; i++)
            {
                Thread.Sleep(50);
                peer.Send(chunk);
            }

            Assert.True(socket.TryReceiveFrameBytes(TimeSpan.FromSeconds(2), out var message));
            Assert.Equal(size, message!.Length);
        }

        [Fact]
        public void PeerThatGoesSilentAfterAMessageIsDisconnectedByTheHeartbeat()
        {
            // Input from the peer cancels the heartbeat timeout; a peer that then stops answering PINGs must still
            // be disconnected: the next PING arms the timeout again. The message arrives while a timeout is armed
            // (after the first PING), so the cancel is real.
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            int port = ((IPEndPoint)listener.LocalEndpoint).Port;

            using var socket = new DealerSocket();
            socket.Options.HeartbeatInterval = TimeSpan.FromMilliseconds(100);
            socket.Options.HeartbeatTimeout = TimeSpan.FromMilliseconds(500);
            socket.Connect($"tcp://127.0.0.1:{port}");

            using var peer = listener.AcceptSocket();
            listener.Stop();
            peer.Send(new byte[64]
            {
                0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0x7f, 3, 0, (byte) 'N', (byte) 'U', (byte) 'L', (byte) 'L',
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
            }); // V3 Greeting
            peer.Send(new byte[43]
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

            // The first PING goes 100 ms after the handshake and arms the 500 ms timeout; the message arrives in between.
            Thread.Sleep(250);
            peer.Send(new byte[] { 0, 1, 7 }); // one message while the timeout is armed, then silence

            Assert.True(socket.TryReceiveFrameBytes(TimeSpan.FromSeconds(2), out var message));
            Assert.Equal(new byte[] { 7 }, message);

            // The peer reads what the socket sends (its greeting, READY, PINGs) and answers nothing: the socket
            // must close the connection, which reads here as 0 bytes or a reset.
            peer.ReceiveTimeout = 5000;
            var buffer = new byte[256];
            var closed = false;
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            while (!closed && stopwatch.Elapsed < TimeSpan.FromSeconds(5))
            {
                try
                {
                    closed = peer.Receive(buffer) == 0;
                }
                catch (SocketException e) when (e.SocketErrorCode != SocketError.TimedOut)
                {
                    closed = true;
                }
                catch (SocketException)
                {
                    break;
                }
            }

            Assert.True(closed, "the heartbeat timeout closed the silent connection");
            Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(3), $"closed after {stopwatch.Elapsed}");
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
        public void RouterHeartbeatTimerIsCancelledWhenTheRoutingIdCannotBePushed()
        {
            // A ROUTER's engine cannot push the peer's routing id when the session's pipe is being shut
            // down (here by Unbind) as the handshake completes. MechanismReady then returns early and is
            // called again. It added a heartbeat timer each time, the engine cancelled only one when it
            // terminated, and the other fired on the unplugged engine: a NullReferenceException on the
            // I/O thread, which ends the process (#1010).
            using (var router = new RouterSocket())
            {
                router.Options.HeartbeatInterval = TimeSpan.FromMilliseconds(50);
                router.BindRandomPort("tcp://127.0.0.1");
                var endpoint = router.Options.LastEndpoint!;
                var port = int.Parse(endpoint.Substring(endpoint.LastIndexOf(':') + 1));

                using (var raw = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))
                {
                    raw.Connect(IPAddress.Loopback, port);
                    raw.Send(new byte[64]
                    {
                        0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0x7f, 3, 0, (byte) 'N', (byte) 'U', (byte) 'L', (byte) 'L',
                        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
                    }); // V3 Greeting
                    ReadRawXBytes(raw, 64); // the router's greeting

                    // The session terminates its pipe; the router socket, not used meanwhile, does not
                    // acknowledge, so the pipe stays shut down and the engine stays alive.
                    router.Unbind(endpoint);
                    Thread.Sleep(200);

                    raw.Send(new byte[43]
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
                    Thread.Sleep(200);
                }
            }

            // Closing the connection terminates the engine; a heartbeat timer left behind fires meanwhile.
            Thread.Sleep(500);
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