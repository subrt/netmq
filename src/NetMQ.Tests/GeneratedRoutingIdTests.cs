using System;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using NetMQ.Core.Patterns;
using NetMQ.Sockets;
using Xunit;

namespace NetMQ.Tests
{
    // A ROUTER generates a routing id (a zero byte and a counter) for a peer that announces none, and for the pipe a
    // handover takes an id from. A peer may announce such an id as its own: when the counter reached it, the second pipe
    // was added under the same id, and the ArgumentException on the socket's thread ended its user's receive or poller.
    // The counter starts at random; the tests set it to make the collision certain. Without the fix a test fails, and
    // the socket the exception left half-attached cannot be torn down: the run then hangs at cleanup (run with
    // --blame-hang-timeout).
    public class GeneratedRoutingIdTests : IClassFixture<CleanupAfterFixture>
    {
        public GeneratedRoutingIdTests() => NetMQConfig.Cleanup();

        [Fact]
        public void AnAnonymousPeer_GetsAnIdNoPeerHolds()
        {
            using var router = new RouterSocket();
            int port = router.BindRandomPort("tcp://127.0.0.1");
            int next = SetNextPeerId(router, 0x1234);

            using var holder = Peer(router, port, Generated(next), out _);
            using var holder2 = Peer(router, port, Generated(next + 1), out _);
            using var anonymous = Peer(router, port, null, out var generated);

            Assert.NotEqual(Generated(next), generated);
            Assert.NotEqual(Generated(next + 1), generated);
            AssertRoutes(router, anonymous, generated);
            AssertRoutes(router, holder, Generated(next));
            AssertRoutes(router, holder2, Generated(next + 1));
        }

        [Fact]
        public void ATakenOverPipe_GetsAnIdNoPeerHolds()
        {
            using var router = new RouterSocket();
            router.Options.RouterHandover = true;
            int port = router.BindRandomPort("tcp://127.0.0.1");
            int next = SetNextPeerId(router, 0x5678);

            using var holder = Peer(router, port, Generated(next), out _);
            var x = Encoding.ASCII.GetBytes("x");
            using var first = Peer(router, port, x, out _);
            using var second = Peer(router, port, x, out _); // takes "x" over: the first's pipe gets a generated id

            AssertRoutes(router, holder, Generated(next));
            AssertRoutes(router, second, x);
        }

        // STREAM, PEER and SERVER generate every id (a peer cannot choose one), so only the counter coming round again
        // to an id a live connection holds - after 2^32 others - collides; adding it threw the same way.
        [Fact]
        public void AStreamSocket_SkipsAnIdInUse()
        {
            using var stream = new StreamSocket();
            int port = stream.BindRandomPort("tcp://127.0.0.1");

            SetCounter(stream.SocketHandle, "m_nextPeerId", 0x2222);
            using var first = RawPeer(port, "first");
            var firstId = stream.ReceiveFrameBytes();
            Assert.Equal("first", stream.ReceiveFrameString());

            SetCounter(stream.SocketHandle, "m_nextPeerId", 0x2222); // round again
            using var second = RawPeer(port, "second");
            Assert.True(stream.TryReceiveFrameBytes(TimeSpan.FromSeconds(10), out var secondId));
            Assert.Equal("second", stream.ReceiveFrameString());
            Assert.NotEqual(firstId, secondId);

            stream.SendMoreFrame(firstId).SendFrame("to first");
            Assert.Equal("to first", ReadText(first, 8));
        }

        [Fact]
        public void APeerSocket_SkipsAnIdInUse()
        {
            using var bound = new PeerSocket();
            int port = bound.BindRandomPort("tcp://127.0.0.1");

            SetCounter(bound.SocketHandle, "m_nextPeerId", 0x3333u);
            using var first = new PeerSocket();
            var firstId = ConnectAndSend(bound, first, port, "first");

            SetCounter(bound.SocketHandle, "m_nextPeerId", 0x3333u);
            using var second = new PeerSocket();
            var secondId = ConnectAndSend(bound, second, port, "second");
            Assert.NotEqual(firstId, secondId);

            bound.SendMoreFrame(firstId).SendFrame("to first");
            Assert.True(first.TryReceiveFrameBytes(TimeSpan.FromSeconds(10), out _));
            Assert.Equal("to first", first.ReceiveFrameString());
        }

        [Fact]
        public void AServerSocket_SkipsAnIdInUse()
        {
            using var server = new ServerSocket();
            int port = server.BindRandomPort("tcp://127.0.0.1");

            SetCounter(server.m_socketHandle, "m_nextRoutingId", 0x4444u);
            using var first = new ClientSocket();
            first.Connect($"tcp://127.0.0.1:{port}");
            first.Send("first");
            Assert.True(server.TryReceiveString(TimeSpan.FromSeconds(10), out var firstId, out var text));
            Assert.Equal("first", text);

            SetCounter(server.m_socketHandle, "m_nextRoutingId", 0x4444u);
            using var second = new ClientSocket();
            second.Connect($"tcp://127.0.0.1:{port}");
            second.Send("second");
            Assert.True(server.TryReceiveString(TimeSpan.FromSeconds(10), out var secondId, out text));
            Assert.Equal("second", text);
            Assert.NotEqual(firstId, secondId);

            server.Send(firstId, "to first");
            Assert.True(first.TryReceiveString(TimeSpan.FromSeconds(10), out text));
            Assert.Equal("to first", text);
        }

        private static void SetCounter(object socket, string fieldName, object value)
        {
            var field = socket.GetType().GetField(fieldName, BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(field);
            field!.SetValue(socket, value);
        }

        private static TcpClient RawPeer(int port, string text)
        {
            var client = new TcpClient(AddressFamily.InterNetwork);
            client.Connect(IPAddress.Loopback, port);
            client.Client.Send(Encoding.ASCII.GetBytes(text));
            return client;
        }

        private static string ReadText(TcpClient client, int length)
        {
            client.Client.ReceiveTimeout = 10_000;
            var buffer = new byte[length];
            int read = 0;
            while (read < length)
                read += client.Client.Receive(buffer, read, length - read, SocketFlags.None);
            return Encoding.ASCII.GetString(buffer);
        }

        // Connects a peer to the bound one and sends; returns the id the bound peer knows it by.
        private static byte[] ConnectAndSend(PeerSocket bound, PeerSocket peer, int port, string text)
        {
            var boundId = peer.ConnectPeer($"tcp://127.0.0.1:{port}");
            peer.SendMoreFrame(boundId).SendFrame(text);
            Assert.True(bound.TryReceiveFrameBytes(TimeSpan.FromSeconds(10), out var id));
            Assert.Equal(text, bound.ReceiveFrameString());
            return id!;
        }

        private static int SetNextPeerId(RouterSocket router, int value)
        {
            var field = typeof(Router).GetField("m_nextPeerId", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(field);
            field!.SetValue(router.SocketHandle, value);
            return value;
        }

        private static byte[] Generated(int counter)
        {
            var identity = new byte[5];
            Buffer.BlockCopy(BitConverter.GetBytes(counter), 0, identity, 1, 4);
            return identity;
        }

        // A dealer with the given routing id (null: none), identified by the router (it read the dealer's first message)
        // by the time this returns; received: the id the router knows it by.
        private static DealerSocket Peer(RouterSocket router, int port, byte[]? identity, out byte[] received)
        {
            var dealer = new DealerSocket();
            try
            {
                if (identity != null)
                    dealer.Options.Identity = identity;
                dealer.Connect($"tcp://127.0.0.1:{port}");
                received = ReceiveFrom(router, dealer, "hello");
                if (identity != null)
                    Assert.Equal(identity, received);
                return dealer;
            }
            catch
            {
                // left open, it would hold the context's cleanup (and the whole run) when the router throws
                dealer.Dispose();
                throw;
            }
        }

        private static byte[] ReceiveFrom(RouterSocket router, DealerSocket dealer, string text)
        {
            dealer.SendFrame(text);
            Assert.True(router.TryReceiveFrameBytes(TimeSpan.FromSeconds(10), out var identity));
            Assert.Equal(text, router.ReceiveFrameString());
            return identity!;
        }

        private static void AssertRoutes(RouterSocket router, DealerSocket dealer, byte[] identity)
        {
            Assert.Equal(identity, ReceiveFrom(router, dealer, "ping"));
            router.SendMoreFrame(identity).SendFrame("pong");
            Assert.True(dealer.TryReceiveFrameString(TimeSpan.FromSeconds(10), out var reply));
            Assert.Equal("pong", reply);
        }
    }
}
