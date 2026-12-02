using System;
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
    }
}
