using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;
using System.Text;
using NetMQ.Sockets;
using Xunit;

namespace NetMQ.Tests
{
    // A peer's routing id is at most 255 bytes, as Options.Identity allows a sender. A ZMTP 1.0 or 2.0 peer sends it as
    // its first message, bounded only by MaxMsgSize; a ZMTP 3 peer as its READY's Identity property, bounded by nothing
    // but the command. A ROUTER keeps it and copies it with every message the peer sends: one large id, then many small
    // messages, made the socket's user allocate and copy the id for each.
    public class RoutingIdSizeTests : IClassFixture<CleanupAfterFixture>
    {
        public RoutingIdSizeTests() => NetMQConfig.Cleanup();

        [Theory]
        [InlineData(1, 255)]
        [InlineData(1, 256)]
        [InlineData(3, 255)]
        [InlineData(3, 256)]
        public void ARoutingIdOver255Bytes_FailsTheConnection(int zmtpVersion, int length)
        {
            using var router = new RouterSocket();
            int port = router.BindRandomPort("tcp://127.0.0.1");

            var identity = new byte[length];
            for (int i = 0; i < length; i++)
                identity[i] = (byte)('a' + i % 26);
            var bytes = new List<byte>();
            if (zmtpVersion == 1)
            {
                // an unversioned ZMTP 1.0 peer: its routing id is its first frame (0xFF, an 8-byte length, flags, body)
                bytes.AddRange(V1Frame(identity));
                bytes.AddRange(V1Frame(Encoding.ASCII.GetBytes("hello")));
            }
            else
            {
                bytes.AddRange(Greeting());
                bytes.AddRange(Ready("DEALER", identity));
                bytes.AddRange(new byte[] { 0x00, 5 });
                bytes.AddRange(Encoding.ASCII.GetBytes("hello"));
            }

            using var peer = new TcpClient(AddressFamily.InterNetwork);
            peer.Connect(IPAddress.Loopback, port);
            peer.Client.Send(bytes.ToArray());

            if (length <= 255)
            {
                Assert.True(router.TryReceiveFrameBytes(TimeSpan.FromSeconds(10), out var received));
                Assert.Equal(identity, received);
                Assert.Equal("hello", router.ReceiveFrameString());
                return;
            }

            // The router closes the connection (the read ends, or is reset) and delivers nothing.
            peer.Client.ReceiveTimeout = 10_000;
            var buffer = new byte[256];
            try
            {
                while (peer.Client.Receive(buffer) > 0)
                {
                    // the router's greeting
                }
            }
            catch (SocketException e) when (e.SocketErrorCode == SocketError.ConnectionReset)
            {
            }

            Assert.False(router.TryReceiveFrameBytes(TimeSpan.FromMilliseconds(200), out _));
        }

        private static byte[] V1Frame(byte[] body)
        {
            var frame = new List<byte> { 0xff };
            var length = BitConverter.GetBytes((long)body.Length + 1);
            if (BitConverter.IsLittleEndian)
                Array.Reverse(length);
            frame.AddRange(length);
            frame.Add(0);
            frame.AddRange(body);
            return frame.ToArray();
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

        // A READY in a long command frame (0x06, an 8-byte size), with Socket-Type and Identity.
        private static byte[] Ready(string socketType, byte[] identity)
        {
            var body = new List<byte> { 5 };
            body.AddRange(Encoding.ASCII.GetBytes("READY"));
            AddProperty(body, "Socket-Type", Encoding.ASCII.GetBytes(socketType));
            AddProperty(body, "Identity", identity);
            var frame = new List<byte> { 0x06 };
            var size = BitConverter.GetBytes((long)body.Count);
            if (BitConverter.IsLittleEndian)
                Array.Reverse(size);
            frame.AddRange(size);
            frame.AddRange(body);
            return frame.ToArray();
        }

        private static void AddProperty(List<byte> body, string name, byte[] value)
        {
            body.Add((byte)name.Length);
            body.AddRange(Encoding.ASCII.GetBytes(name));
            var length = BitConverter.GetBytes(value.Length);
            if (BitConverter.IsLittleEndian)
                Array.Reverse(length);
            body.AddRange(length);
            body.AddRange(value);
        }
    }
}
