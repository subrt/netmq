using System;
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
    // The counter starts at random; the tests set it to make the collision certain.
    public class RouterGeneratedIdentityTests : IClassFixture<CleanupAfterFixture>
    {
        public RouterGeneratedIdentityTests() => NetMQConfig.Cleanup();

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
            if (identity != null)
                dealer.Options.Identity = identity;
            dealer.Connect($"tcp://127.0.0.1:{port}");
            received = ReceiveFrom(router, dealer, "hello");
            if (identity != null)
                Assert.Equal(identity, received);
            return dealer;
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
