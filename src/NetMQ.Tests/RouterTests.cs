using System;
using Xunit;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using NetMQ.Sockets;

// ReSharper disable AccessToDisposedClosure

namespace NetMQ.Tests
{
    public class RouterTests : IClassFixture<CleanupAfterFixture>
    {
        public RouterTests() => NetMQConfig.Cleanup();

        [Fact]
        public void Mandatory()
        {
            using (var router = new RouterSocket())
            {
                router.Options.RouterMandatory = true;
                int port = router.BindRandomPort("tcp://127.0.0.1");

                using (var dealer = new DealerSocket())
                {
                    dealer.Options.Identity = Encoding.ASCII.GetBytes("1");
                    dealer.Connect($"tcp://127.0.0.1:{port}");

                    dealer.SendFrame("Hello");

                    Assert.Equal("1", router.ReceiveFrameString());
                    Assert.Equal("Hello", router.ReceiveFrameString());
                }

                Thread.Sleep(100);

                Assert.Throws<HostUnreachableException>(() => router.SendMoreFrame("1").SendFrame("Hello"));
            }
        }

        [Fact]
        public void ReceiveReadyDot35Bug()
        {
            // In .NET 3.5, we saw an issue where ReceiveReady would be raised every second despite nothing being received
            using (var server = new RouterSocket())
            {
                server.BindRandomPort("tcp://127.0.0.1");
                server.ReceiveReady += (s, e) => Assert.Fail( "Should not receive");

                Assert.False(server.Poll(TimeSpan.FromMilliseconds(1500)));
            }
        }

        [Fact]
        public void TwoMessagesFromRouterToDealer()
        {
            using (var server = new RouterSocket())
            using (var client = new DealerSocket())
            using (var poller = new NetMQPoller { client })
            {
                var port = server.BindRandomPort("tcp://*");
                client.Connect("tcp://127.0.0.1:" + port);
                var cnt = 0;
                client.ReceiveReady += (sender, e) =>
                {
                    e.Socket.ReceiveMultipartStrings();
                    cnt++;
                    if (cnt == 2)
                    {
                        poller.Stop();
                    }
                };
                byte[] clientId = Encoding.Unicode.GetBytes("ClientId");
                client.Options.Identity = clientId;

                const string request = "GET /\r\n";

                const string response = "HTTP/1.0 200 OK\r\n" +
                        "Content-Type: text/plain\r\n" +
                        "\r\n" +
                        "Hello, World!";

                client.SendFrame(request);

                byte[] serverId = server.ReceiveFrameBytes();
                Assert.Equal(request, server.ReceiveFrameString());

                // two messages in a row, not frames
                server.SendMoreFrame(serverId).SendFrame(response);
                server.SendMoreFrame(serverId).SendFrame(response);

                poller.Run();
            }
        }

        [Fact]
        public void Handover()
        {
            using (var router = new RouterSocket())
            using (var dealer1 = new DealerSocket())
            {
                router.Options.RouterHandover = true;
                router.Bind("inproc://127.0.0.1:5555");
                dealer1.Options.Identity = Encoding.ASCII.GetBytes("ID");
                dealer1.Connect("inproc://127.0.0.1:5555");
                dealer1.SendMoreFrame("Hello").SendFrame("World");

                var identity = router.ReceiveFrameString();
                Assert.Equal("ID", identity);

                using (var dealer2 = new DealerSocket())
                {
                    dealer2.Options.Identity = Encoding.ASCII.GetBytes("ID");
                    dealer2.Connect("inproc://127.0.0.1:5555");

                    // We have new peer which should take over, however we are still reading a message
                    var message = router.ReceiveFrameString();
                    Assert.Equal("Hello", message);
                    message = router.ReceiveFrameString();
                    Assert.Equal("World", message);

                    dealer2.SendMoreFrame("Hello").SendFrame("World");
                    identity = router.ReceiveFrameString();
                    Assert.Equal("ID", identity);

                    message = router.ReceiveFrameString();
                    Assert.Equal("Hello", message);

                    message = router.ReceiveFrameString();
                    Assert.Equal("World", message);
                }
            }
        }

        [Fact]
        public void RoutingKeys() 
        {
            using var router = new RouterSocket("inproc://routing-keys");
            using var dealer = new DealerSocket("inproc://routing-keys");

            dealer.SendRoutingKeys(new RoutingKey(1)).SendFrame("Hello");
            
            var keys = router.ReceiveRoutingKeys();
            var message = router.ReceiveFrameString();

            Assert.Equal("Hello", message);

            router.SendRoutingKeys(keys).SendFrame("World");

            dealer.ReceiveRoutingKeys();
            var reply = dealer.ReceiveFrameString();

            Assert.Equal("World", reply);
        }

        [Fact]
        public void LastPeerAddress_IsTheAddressOfTheConnectionThatDeliveredTheMessage()
        {
            using var router = new RouterSocket();
            router.Options.RouterHandover = true;
            int port = router.BindRandomPort("tcp://127.0.0.1");
            Assert.Null(router.LastPeerAddress);

            using var first = ConnectZmtp1Peer(port, "taken", "from the first");
            Assert.Equal("taken", router.ReceiveFrameString());
            Assert.Equal(first.Client.LocalEndPoint!.ToString(), router.LastPeerAddress);
            Assert.Equal("from the first", router.ReceiveFrameString());

            // A second connection takes the routing id over: its message is its own address's, not the first's.
            using var second = ConnectZmtp1Peer(port, "taken", "from the second");
            Assert.Equal("taken", router.ReceiveFrameString());
            Assert.Equal(second.Client.LocalEndPoint!.ToString(), router.LastPeerAddress);
            Assert.NotEqual(first.Client.LocalEndPoint!.ToString(), router.LastPeerAddress);
            Assert.Equal("from the second", router.ReceiveFrameString());

            // It is the message's connection, also when the socket was polled first (the message is then prefetched):
            // and until its routing id is received, it is still the previous message's.
            using var third = ConnectZmtp1Peer(port, "another", "from the third");
            Assert.True(SpinWait.SpinUntil(() => router.HasIn, TimeSpan.FromSeconds(5)));
            Assert.Equal(second.Client.LocalEndPoint!.ToString(), router.LastPeerAddress);
            Assert.Equal("another", router.ReceiveFrameString());
            Assert.Equal(third.Client.LocalEndPoint!.ToString(), router.LastPeerAddress);
        }

        [Fact]
        public void LastPeerAddress_IsAZmtp3PeersAddress_AndNullOnInproc()
        {
            using (var router = new RouterSocket())
            using (var dealer = new DealerSocket())
            {
                int port = router.BindRandomPort("tcp://127.0.0.1");
                dealer.Options.Identity = Encoding.ASCII.GetBytes("zmtp3");
                dealer.Connect($"tcp://127.0.0.1:{port}");
                dealer.SendFrame("Hello");

                Assert.Equal("zmtp3", router.ReceiveFrameString());
                Assert.StartsWith("127.0.0.1:", router.LastPeerAddress);
                Assert.Equal("Hello", router.ReceiveFrameString());
            }

            // An inproc peer has none: null even after a TCP peer's message (not merely "nothing received yet").
            using (var router = new RouterSocket())
            using (var tcpDealer = new DealerSocket())
            using (var inprocDealer = new DealerSocket())
            {
                int port = router.BindRandomPort("tcp://127.0.0.1");
                router.Bind("inproc://last-peer-address");
                tcpDealer.Connect($"tcp://127.0.0.1:{port}");
                tcpDealer.SendFrame("Hello");
                router.ReceiveFrameBytes();
                Assert.NotNull(router.LastPeerAddress);
                router.ReceiveFrameString();

                inprocDealer.Connect("inproc://last-peer-address");
                inprocDealer.SendFrame("Hello");
                router.ReceiveFrameBytes();
                Assert.Null(router.LastPeerAddress);
                router.ReceiveFrameString();

                // The same after a poll (the prefetch path a NetMQPoller takes), following a TCP peer's message that was
                // prefetched too: a stale prefetched address would show here.
                tcpDealer.SendFrame("Hello");
                Assert.True(SpinWait.SpinUntil(() => router.HasIn, TimeSpan.FromSeconds(5)));
                router.ReceiveFrameBytes();
                Assert.NotNull(router.LastPeerAddress);
                router.ReceiveFrameString();
                inprocDealer.SendFrame("Hello");
                Assert.True(SpinWait.SpinUntil(() => router.HasIn, TimeSpan.FromSeconds(5)));
                router.ReceiveFrameBytes();
                Assert.Null(router.LastPeerAddress);
                router.ReceiveFrameString();
            }
        }

        [Fact]
        public void LastPeerAddress_OfAConnectingRouter_IsItsConnections()
        {
            // A connecting socket's session makes its pipe before any connection (SocketBase.Connect): the address is
            // set when a connection attaches to it (SessionBase.ProcessAttach sets it again on every attach; a reconnect
            // is not exercised here).
            using var router = new RouterSocket();
            using var dealer = new DealerSocket();
            dealer.Options.Identity = Encoding.ASCII.GetBytes("dealer");
            int port = dealer.BindRandomPort("tcp://127.0.0.1");
            router.Connect($"tcp://127.0.0.1:{port}");
            dealer.SendFrame("first");
            Assert.Equal("dealer", router.ReceiveFrameString());
            Assert.Equal($"127.0.0.1:{port}", router.LastPeerAddress);
            Assert.Equal("first", router.ReceiveFrameString());

        }

        // A ZMTP 1.0 peer: its routing id, then one message; a raw TCP client, so its own address is known.
        private static TcpClient ConnectZmtp1Peer(int port, string routingId, string text)
        {
            var client = new TcpClient(AddressFamily.InterNetwork);
            client.Connect(IPAddress.Loopback, port);
            var stream = client.GetStream();
            byte[] Frame(string text)
            {
                byte[] body = Encoding.ASCII.GetBytes(text);
                var frame = new byte[body.Length + 2];
                frame[0] = (byte)(body.Length + 1);
                body.CopyTo(frame, 2);
                return frame;
            }
            var identity = Frame(routingId);
            stream.Write(identity, 0, identity.Length);
            var message = Frame(text);
            stream.Write(message, 0, message.Length);
            return client;
        }
    }
}
