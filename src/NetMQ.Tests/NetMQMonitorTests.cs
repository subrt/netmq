using System;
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

        [Fact]
        public async Task EventsFromSeveralIOThreads_AllReachTheMonitor()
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
                Assert.Same(task, await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(5))));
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
