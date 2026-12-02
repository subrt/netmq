using System;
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
                // 0xFF and an 8-byte length (flags included) of 0x7FFFFFD0, then the flags: an unversioned ZMTP 1.0 frame.
                peer.Client.Send(new byte[] { 0xff, 0, 0, 0, 0, 0x7f, 0xff, 0xff, 0xd0, 0 });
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
    }
}
