using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;
using System.Text;
using NetMQ.Sockets;
using Xunit;

namespace NetMQ.Tests
{
    public class V1DecoderTests : IClassFixture<CleanupAfterFixture>
    {
        public V1DecoderTests() => NetMQConfig.Cleanup();

        // A ZMTP 1.0 frame announcing a body larger than a .NET array can hold (0x7FFFFFC8 to 0x7FFFFFFF bytes): the decoder
        // allocated it, and the OutOfMemoryException on the I/O thread ended the process. Any peer of a plaintext socket
        // without MaxMsgSize could send the 10 bytes.
        [Fact]
        public void AFrameLargerThanAnArray_FailsTheConnection()
        {
            using var router = new RouterSocket();
            int port = router.BindRandomPort("tcp://127.0.0.1");

            using (var peer = new TcpClient(AddressFamily.InterNetwork))
            {
                peer.Connect(IPAddress.Loopback, port);
                // 0xFF and an 8-byte length (flags included) of 0x7FFFFFC9, then the flags: an unversioned ZMTP 1.0 frame
                // whose body, 0x7FFFFFC8 bytes, is the smallest no .NET array can hold.
                peer.Client.Send(new byte[] { 0xff, 0, 0, 0, 0, 0x7f, 0xff, 0xff, 0xc9, 0 });
                var buffer = new byte[256];
                peer.Client.ReceiveTimeout = 10_000;
                while (peer.Client.Receive(buffer) > 0)
                {
                    // the server's greeting; then the connection is closed (a timeout throws)
                }
            }

            using var dealer = new DealerSocket();
            dealer.Options.Identity = Encoding.ASCII.GetBytes("after");
            dealer.Connect($"tcp://127.0.0.1:{port}");
            dealer.SendFrame("alive");
            Assert.True(router.TryReceiveFrameString(TimeSpan.FromSeconds(10), out var identity));
            Assert.Equal("after", identity);
            Assert.Equal("alive", router.ReceiveFrameString());
        }

        // A frame with an 8-byte length still arrives whole (300 bytes here: a bound grossly too strict, refusing every
        // such length, fails this; one a few bytes too strict near 2 GB would not).
        [Fact]
        public void AFrameWithAnEightByteLength_Arrives()
        {
            using var router = new RouterSocket();
            int port = router.BindRandomPort("tcp://127.0.0.1");

            using var peer = new TcpClient(AddressFamily.InterNetwork);
            peer.Connect(IPAddress.Loopback, port);
            var body = new byte[300];
            for (int i = 0; i < body.Length; i++)
                body[i] = (byte)i;
            var bytes = new List<byte>();
            bytes.AddRange(LongFrame(Encoding.ASCII.GetBytes("v1"))); // its routing id, as an unversioned ZMTP 1.0 peer
            bytes.AddRange(LongFrame(body));
            peer.Client.Send(bytes.ToArray());

            Assert.True(router.TryReceiveFrameBytes(TimeSpan.FromSeconds(10), out var identity));
            Assert.Equal("v1", Encoding.ASCII.GetString(identity));
            Assert.Equal(body, router.ReceiveFrameBytes());
        }

        // 0xFF, the 8-byte length (flags included), the flags (none), the body.
        private static byte[] LongFrame(byte[] body)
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
    }
}
