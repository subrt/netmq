using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using AsyncIO;
using NetMQ.Core;
using NetMQ.Monitoring;
using NetMQ.Sockets;
using Xunit;

namespace NetMQ.Tests
{
    [Trait("Category", "Monitor")]
    public class NetMQMonitorTests : IClassFixture<CleanupAfterFixture>
    {
        public NetMQMonitorTests() => NetMQConfig.Cleanup();

        [Fact]
        public void Monitoring()
        {
            using (var rep = new ResponseSocket())
            using (var req = new RequestSocket())
            using (var monitor = new NetMQMonitor(rep, "inproc://rep.inproc", SocketEvents.Accepted | SocketEvents.Listening))
            {
                var listening = false;
                var accepted = false;

                monitor.Accepted += (s, a) => { accepted = true; };
                monitor.Listening += (s, a) => { listening = true; };

                monitor.Timeout = TimeSpan.FromMilliseconds(100);

                var monitorTask = Task.Factory.StartNew(monitor.Start);

                Thread.Sleep(10);

                var port = rep.BindRandomPort("tcp://127.0.0.1");

                req.Connect("tcp://127.0.0.1:" + port);

                req.SendFrame("a");
                rep.SkipFrame();

                rep.SendFrame("b");
                req.SkipFrame();

                Thread.Sleep(200);

                Assert.True(listening);
                Assert.True(accepted);

                monitor.Stop();

                Thread.Sleep(200);

                Assert.True(monitorTask.IsCompleted);
            }
        }


        [Fact]
        public async Task StartAsync()
        {
            using (var rep = new ResponseSocket())
            using (var monitor = new NetMQMonitor(rep, "inproc://foo", SocketEvents.Closed))
            {
                var task = monitor.StartAsync();
                Thread.Sleep(200);
                Assert.Equal(TaskStatus.Running, task.Status);
                monitor.Stop();
                var completedTask = await Task.WhenAny(task, Task.Delay(5000));
                Assert.Equal(task, completedTask);
            }
        }


        [Fact]
        public void NoHangWhenMonitoringUnboundInprocAddress()
        {
            using (var monitor = new NetMQMonitor(new PairSocket(), "inproc://unbound-inproc-address", ownsSocket: true))
            {
                var task = Task.Factory.StartNew(monitor.Start);
                monitor.Stop();

                var ex = Assert.Throws<AggregateException>(() => task.Wait(TimeSpan.FromMilliseconds(1000)));
                Assert.Single(ex.InnerExceptions);
                Assert.True(ex.InnerExceptions.Single() is EndpointNotFoundException);
            }
        }

        [Fact]
        public void ErrorCodeTest()
        {
            using (var req = new RequestSocket())
            using (var rep = new ResponseSocket())
            using (var monitor = new NetMQMonitor(req, "inproc://rep.inproc", SocketEvents.ConnectDelayed))
            {
                var eventArrived = false;

                monitor.ConnectDelayed += (s, a) => { eventArrived = true; };

                monitor.Timeout = TimeSpan.FromMilliseconds(100);

                var monitorTask = Task.Factory.StartNew(monitor.Start);
                Thread.Sleep(10);

                var port = rep.BindRandomPort("tcp://127.0.0.1");

                req.Connect("tcp://127.0.0.1:" + port);

                req.SendFrame("a");
                rep.SkipFrame();

                rep.SendFrame("b");
                req.SkipFrame();

                Thread.Sleep(200);

                Assert.True(eventArrived);

                monitor.Stop();

                Thread.Sleep(200);

                Assert.True(monitorTask.IsCompleted);
            }
        }

        [Fact]
        public async Task  MonitorDisposeProperlyWhenDisposedAfterMonitoredTcpSocket()
        {
            // The bug:
            // Given we monitor a netmq tcp socket
            // Given we disposed of the monitored socket first
            // When we dispose of the monitor
            // Then our monitor is Faulted with a EndpointNotFoundException
            // And monitor can't be stopped or disposed

            using (var res = new ResponseSocket())
            {
                NetMQMonitor monitor;
                using (var req = new RequestSocket())
                {
                    monitor = new NetMQMonitor(req, "inproc://#monitor", SocketEvents.All);
                    _ = Task.Factory.StartNew(monitor.Start);

                    // Bug only occurs when monitoring a tcp socket
                    var port = res.BindRandomPort("tcp://127.0.0.1");
                    req.Connect("tcp://127.0.0.1:" + port);

                    req.SendFrame("question");
                    Assert.Equal("question", res.ReceiveFrameString());
                    res.SendFrame("response");
                    Assert.Equal("response", req.ReceiveFrameString());
                }

                await Task.Delay(100);
                // Monitor.Dispose should complete
                var task = Task.Factory.StartNew(() => monitor.Dispose());
                var completedTask = await Task.WhenAny(task, Task.Delay(5000));
                Assert.Equal(task, completedTask);
            }
            // NOTE If this test fails, it will hang because context.Dispose will block
        }

        private sealed class HandshakeEvents : IDisposable
        {
            private readonly NetMQMonitor m_monitor;
            private readonly Task m_task;

            public HandshakeEvents(NetMQSocket socket)
            {
                m_monitor = new NetMQMonitor(socket, "inproc://handshake-events-" + Guid.NewGuid().ToString("N"),
                    SocketEvents.HandshakeFailed | SocketEvents.HandshakeSucceeded);
                m_monitor.HandshakeFailed += (s, e) => Failed.Add(e);
                m_monitor.HandshakeSucceeded += (s, e) => Succeeded.Add(e);
                m_task = m_monitor.StartAsync();
                Thread.Sleep(100); // the monitor's socket connects to the monitored socket's endpoint
            }

            public BlockingCollection<NetMQMonitorHandshakeEventArgs> Failed { get; } = new BlockingCollection<NetMQMonitorHandshakeEventArgs>();

            public BlockingCollection<NetMQMonitorHandshakeEventArgs> Succeeded { get; } = new BlockingCollection<NetMQMonitorHandshakeEventArgs>();

            public void Dispose()
            {
                m_monitor.Stop();
                m_task.Wait(TimeSpan.FromSeconds(5));
                m_monitor.Dispose();
            }
        }

        [Fact]
        public void ACurvePeerWithoutTheServersKey_RaisesHandshakeFailedWithItsAddress()
        {
            var serverPair = new NetMQCertificate();
            using var server = new RouterSocket();
            server.Options.CurveServer = true;
            server.Options.CurveCertificate = serverPair;
            using var events = new HandshakeEvents(server);
            int port = server.BindRandomPort("tcp://127.0.0.1");

            using var client = new DealerSocket();
            client.Options.CurveServerKey = new NetMQCertificate().PublicKey; // another server's key
            client.Options.CurveCertificate = new NetMQCertificate();
            client.Connect("tcp://127.0.0.1:" + port);

            Assert.True(events.Failed.TryTake(out var failed, TimeSpan.FromSeconds(5)));
            Assert.Equal(SocketEvents.HandshakeFailed, failed!.SocketEvent);
            Assert.StartsWith("127.0.0.1:", failed.RemoteAddress);
            Assert.Null(failed.RoutingId);
            Assert.Empty(events.Succeeded);
        }

        [Fact]
        public void ACurvePeerWithTheKey_RaisesHandshakeSucceededOnBothEnds()
        {
            var serverPair = new NetMQCertificate();
            using var server = new RouterSocket();
            server.Options.CurveServer = true;
            server.Options.CurveCertificate = serverPair;
            using var serverEvents = new HandshakeEvents(server);
            int port = server.BindRandomPort("tcp://127.0.0.1");

            using var client = new DealerSocket();
            client.Options.Identity = new byte[] { (byte)'p', (byte)'e', (byte)'e', (byte)'r', 1 };
            client.Options.CurveServerKey = serverPair.PublicKey;
            client.Options.CurveCertificate = new NetMQCertificate();
            using var clientEvents = new HandshakeEvents(client);
            client.Connect("tcp://127.0.0.1:" + port);

            Assert.True(serverEvents.Succeeded.TryTake(out var atServer, TimeSpan.FromSeconds(5)));
            Assert.StartsWith("127.0.0.1:", atServer!.RemoteAddress);
            Assert.Equal(client.Options.Identity, atServer.RoutingId); // a ROUTER learns the peer's routing id
            Assert.True(clientEvents.Succeeded.TryTake(out var atClient, TimeSpan.FromSeconds(5)));
            Assert.Equal("127.0.0.1:" + port, atClient!.RemoteAddress);
            Assert.Null(atClient.RoutingId); // a DEALER does not receive routing ids
            Assert.Empty(serverEvents.Failed);
            Assert.Empty(clientEvents.Failed);
        }

        [Fact]
        public void AConnectionClosedBeforeItsGreeting_RaisesHandshakeFailedWithItsAddress()
        {
            using var server = new RouterSocket();
            using var events = new HandshakeEvents(server);
            int port = server.BindRandomPort("tcp://127.0.0.1");

            string clientAddress;
            using (var tcp = new TcpClient(AddressFamily.InterNetwork))
            {
                tcp.Connect(IPAddress.Loopback, port);
                clientAddress = tcp.Client.LocalEndPoint!.ToString()!;
                Thread.Sleep(100);
            }

            Assert.True(events.Failed.TryTake(out var failed, TimeSpan.FromSeconds(5)));
            Assert.Equal(clientAddress, failed!.RemoteAddress);
            Assert.Empty(events.Succeeded);
        }

        [Fact]
        public void AConnectionThatNeverCompletesItsHandshake_RaisesHandshakeFailedWhenItTimesOut()
        {
            using var server = new RouterSocket();
            server.Options.HandshakeInterval = TimeSpan.FromMilliseconds(300);
            using var events = new HandshakeEvents(server);
            int port = server.BindRandomPort("tcp://127.0.0.1");

            using var tcp = new TcpClient(AddressFamily.InterNetwork);
            tcp.Connect(IPAddress.Loopback, port); // connects and stays silent
            string clientAddress = tcp.Client.LocalEndPoint!.ToString()!;

            Assert.True(events.Failed.TryTake(out var failed, TimeSpan.FromSeconds(5)));
            Assert.Equal(clientAddress, failed!.RemoteAddress);
            Assert.Empty(events.Succeeded);
        }

        [Fact]
        public void APlaintextSubscriber_RaisesHandshakeSucceededWithoutARoutingId()
        {
            using var publisher = new PublisherSocket();
            using var events = new HandshakeEvents(publisher);
            int port = publisher.BindRandomPort("tcp://127.0.0.1");

            using var subscriber = new SubscriberSocket();
            subscriber.Connect("tcp://127.0.0.1:" + port);

            Assert.True(events.Succeeded.TryTake(out var succeeded, TimeSpan.FromSeconds(5)));
            Assert.StartsWith("127.0.0.1:", succeeded!.RemoteAddress);
            Assert.Null(succeeded.RoutingId);
            Assert.Empty(events.Failed);
        }

        [Fact]
        public void EventsFromSeveralIOThreads_AllReachTheMonitor()
        {
            // A socket's connections run on all of the context's I/O threads, and each raises its events from its own:
            // without a lock they wrote to the monitor's PAIR socket at the same time, which is not thread-safe.
            NetMQConfig.Cleanup();
            NetMQConfig.ThreadPoolSize = 4;
            try
            {
                const int connections = 400;
                using var router = new RouterSocket();
                using var monitor = new NetMQMonitor(router, "inproc://events-from-several-io-threads", SocketEvents.Accepted | SocketEvents.Disconnected);
                int accepted = 0, disconnected = 0;
                monitor.Accepted += (s, e) => Interlocked.Increment(ref accepted);
                monitor.Disconnected += (s, e) => Interlocked.Increment(ref disconnected);
                monitor.Timeout = TimeSpan.FromMilliseconds(50);
                var task = monitor.StartAsync();
                Thread.Sleep(100);
                int port = router.BindRandomPort("tcp://127.0.0.1");

                Parallel.For(0, connections, new ParallelOptions { MaxDegreeOfParallelism = 16 }, _ =>
                {
                    using var tcp = new TcpClient(AddressFamily.InterNetwork);
                    tcp.Connect(IPAddress.Loopback, port);
                    tcp.Client.Send(new byte[] { 0xff, 0, 0, 0, 0, 0, 0, 0, 1, 0x7f }); // a ZMTP signature: the engine reads
                    Thread.Sleep(1);
                });

                var deadline = DateTime.UtcNow.AddSeconds(20);
                while ((Volatile.Read(ref accepted) < connections || Volatile.Read(ref disconnected) < connections) && DateTime.UtcNow < deadline)
                    Thread.Sleep(50);

                monitor.Stop();
                Assert.True(task.Wait(TimeSpan.FromSeconds(5)));
                Assert.Equal(connections, Volatile.Read(ref accepted));
                Assert.Equal(connections, Volatile.Read(ref disconnected));
            }
            finally
            {
                NetMQConfig.Cleanup();
                NetMQConfig.ThreadPoolSize = 1;
            }
        }

        [Fact]
        public void ConvertArgDoesNotThrowForNullSocket()
        {
            AsyncSocket? socket = null;
            MonitorEvent monitorEvent = new MonitorEvent(SocketEvents.All, addr: "", arg: socket!);
            Assert.Null(monitorEvent.ConvertArg<AsyncSocket>());
        }

        [Fact]
        public void ConvertArgDoesNotThrowForNonNullSocket()
        {
            using (AsyncSocket socket = AsyncSocket.CreateIPv4Tcp())
            {
                MonitorEvent monitorEvent = new MonitorEvent(SocketEvents.All, addr: "", arg: socket);
                Assert.Equal(socket, monitorEvent.ConvertArg<AsyncSocket>());
            }
        }

        [Fact]
        public void ConvertArgThrowsForInvalidType()
        {
            AsyncSocket? socket = null;
            MonitorEvent monitorEvent = new MonitorEvent(SocketEvents.All, addr: "", arg: socket!);
            Assert.Throws<ArgumentException>(() => monitorEvent.ConvertArg<int>());
        }
    }
}
