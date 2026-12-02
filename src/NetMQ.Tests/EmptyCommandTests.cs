using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;
using System.Text;
using NetMQ.Sockets;
using Xunit;

namespace NetMQ.Tests
{
    public class EmptyCommandTests : IClassFixture<CleanupAfterFixture>
    {
        public EmptyCommandTests() => NetMQConfig.Cleanup();

        // A peer that sends an empty frame with the command flag: StreamEngine read its command name's length (msg[0]) from
        // a zero-length message, and the IndexOutOfRangeException on the I/O thread ended the process. Any peer of a
        // plaintext socket can send one, and any holder of a CURVE server's public key.
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void AnEmptyCommandFrame_IsIgnored(bool curve)
        {
            using var router = new RouterSocket();
            using var dealer = new DealerSocket();
            if (curve)
            {
                var serverKeys = new NetMQCertificate();
                router.Options.CurveServer = true;
                router.Options.CurveCertificate = serverKeys;
                dealer.Options.CurveServerKey = serverKeys.PublicKey;
                dealer.Options.CurveCertificate = new NetMQCertificate();
            }

            dealer.Options.Identity = Encoding.ASCII.GetBytes("peer");
            int port = router.BindRandomPort("tcp://127.0.0.1");
            dealer.Connect($"tcp://127.0.0.1:{port}");

            var command = new Msg();
            command.InitEmpty();
            command.SetFlags(MsgFlags.Command);
            dealer.Send(ref command, false);
            command.Close();
            dealer.SendFrame("after");

            Assert.True(router.TryReceiveFrameString(TimeSpan.FromSeconds(10), out var identity));
            Assert.Equal("peer", identity);
            Assert.Equal("after", router.ReceiveFrameString());
        }

        // RadioSession parsed a DISH peer's commands again: an empty one threw as above, and a JOIN or LEAVE with a group
        // longer than a message can carry threw setting it. Both on the I/O thread, which ended the process.
        [Theory]
        [InlineData(0)]
        [InlineData(300)]
        public void ARadioIgnoresAnEmptyCommandOrAnOverlongGroup(int groupLength)
        {
            using var radio = new RadioSocket();
            int port = radio.BindRandomPort("tcp://127.0.0.1");

            // Left open until the end: closed with the radio's greeting unread, it would be reset, and a reset can drop
            // what was sent before it.
            using var peer = new TcpClient(AddressFamily.InterNetwork);
            peer.Connect(IPAddress.Loopback, port);
            var bytes = new List<byte>(Greeting());
            bytes.AddRange(Ready("DISH"));
            if (groupLength == 0)
                bytes.AddRange(new byte[] { 0x04, 0x00 });
            else
                bytes.AddRange(LongCommand("JOIN", new string('g', groupLength)));
            peer.Client.Send(bytes.ToArray());

            using var dish = new DishSocket();
            dish.Join("g");
            dish.Connect($"tcp://127.0.0.1:{port}");
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (true)
            {
                radio.Send("g", "after");
                if (dish.TryReceiveString(TimeSpan.FromMilliseconds(100), out var group, out var text))
                {
                    Assert.Equal("g", group);
                    Assert.Equal("after", text);
                    break;
                }

                Assert.True(DateTime.UtcNow < deadline, "the dish received nothing");
            }
        }

        // A heartbeat's PING reached DishSession, which took any frame without MORE in its Group state as an error: the
        // connection failed at every heartbeat. A command is now left to the base session, which ignores it.
        [Fact]
        public void ADishTakesAPingBetweenMessages()
        {
            var listener = new TcpListener(IPAddress.Loopback, 0); // not IDisposable on .NET Framework
            listener.Start();
            try
            {
                int port = ((IPEndPoint)listener.LocalEndpoint).Port;

                using var dish = new DishSocket();
                dish.Join("g");
                dish.Connect($"tcp://127.0.0.1:{port}");

                using var radio = listener.AcceptTcpClient();
                var bytes = new List<byte>(Greeting());
                bytes.AddRange(Ready("RADIO"));
                var ping = new byte[] { 0x04, 7, 4, (byte)'P', (byte)'I', (byte)'N', (byte)'G', 0, 0 }; // PING, TTL 0
                bytes.AddRange(ping); // before a group
                bytes.AddRange(new byte[] { 0x01, 1, (byte)'g' }); // the group (MORE)
                bytes.AddRange(ping); // between a group and its body
                bytes.AddRange(new byte[] { 0x00, 5 });
                bytes.AddRange(Encoding.ASCII.GetBytes("after"));
                radio.Client.Send(bytes.ToArray());

                Assert.True(dish.TryReceiveString(TimeSpan.FromSeconds(10), out var group, out var text));
                Assert.Equal("g", group);
                Assert.Equal("after", text);
            }
            finally
            {
                listener.Stop();
            }
        }

        // The overlong-group check refuses only what Msg.Group cannot hold: a JOIN of 255 characters is taken.
        [Fact]
        public void ARadioTakesAJoinOf255Characters()
        {
            using var radio = new RadioSocket();
            int port = radio.BindRandomPort("tcp://127.0.0.1");

            using var peer = new TcpClient(AddressFamily.InterNetwork);
            peer.Connect(IPAddress.Loopback, port);
            var group = new string('g', 255);
            var bytes = new List<byte>(Greeting());
            bytes.AddRange(Ready("DISH"));
            bytes.AddRange(LongCommand("JOIN", group));
            peer.Client.Send(bytes.ToArray());

            // The radio sends the peer a message of that group once it has taken the JOIN.
            peer.Client.ReceiveTimeout = 100;
            var received = new List<byte>();
            var buffer = new byte[4096];
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (Encoding.ASCII.GetString(received.ToArray()).IndexOf("inside", StringComparison.Ordinal) < 0)
            {
                Assert.True(DateTime.UtcNow < deadline, "the radio sent nothing to the group of 255 characters");
                radio.Send(group, "inside");
                try
                {
                    int read = peer.Client.Receive(buffer);
                    for (int i = 0; i < read; i++)
                        received.Add(buffer[i]);
                }
                catch (SocketException e) when (e.SocketErrorCode == SocketError.TimedOut)
                {
                }
            }
        }

        // A ZMTP 3.0 greeting with the NULL mechanism.
        private static byte[] Greeting()
        {
            var greeting = new byte[64];
            greeting[0] = 0xff;
            greeting[9] = 0x7f;
            greeting[10] = 3;
            Encoding.ASCII.GetBytes("NULL").CopyTo(greeting, 12);
            return greeting;
        }

        private static byte[] Ready(string socketType)
        {
            var body = new List<byte> { 5 };
            body.AddRange(Encoding.ASCII.GetBytes("READY"));
            body.Add(11);
            body.AddRange(Encoding.ASCII.GetBytes("Socket-Type"));
            body.AddRange(new byte[] { 0, 0, 0, (byte)socketType.Length });
            body.AddRange(Encoding.ASCII.GetBytes(socketType));
            var frame = new List<byte> { 0x04, (byte)body.Count };
            frame.AddRange(body);
            return frame.ToArray();
        }

        // A command in a long frame (an 8-byte size): its name, then its data.
        private static byte[] LongCommand(string name, string data)
        {
            var body = new List<byte> { (byte)name.Length };
            body.AddRange(Encoding.ASCII.GetBytes(name));
            body.AddRange(Encoding.ASCII.GetBytes(data));
            var frame = new List<byte> { 0x06 };
            var size = BitConverter.GetBytes((long)body.Count);
            if (BitConverter.IsLittleEndian)
                Array.Reverse(size);
            frame.AddRange(size);
            frame.AddRange(body);
            return frame.ToArray();
        }
    }
}
