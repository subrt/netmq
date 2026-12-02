using System;
using System.Reflection;
using System.Text;
using NetMQ.Core;
using NetMQ.Core.Mechanisms;
using NetMQ.Core.Transports;
using Xunit;

namespace NetMQ.Tests
{
    public class CurveClientCommandOrderTests
    {
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void CurveClient_RefusesAReadyBeforeItsWelcome(bool helloSent)
        {
            // A server needs no key to send READY at once; the client had no session box yet and threw.
            var serverKeys = new NetMQCertificate();
            var clientKeys = new NetMQCertificate();
            var client = new CurveClientMechanism(null!, new Options
            {
                CurvePublicKey = clientKeys.PublicKey,
                CurveSecretKey = clientKeys.SecretKey!,
                CurveServerKey = serverKeys.PublicKey,
            });
            if (helloSent)
            {
                var hello = new Msg();
                hello.InitEmpty();
                Assert.Equal(PullMsgResult.Ok, client.NextHandshakeCommand(ref hello));
            }

            var ready = new Msg();
            ready.InitPool(30);
            ready.Put(5);
            ready.Put(System.Text.Encoding.ASCII, "READY", 1);
            ready.SetFlags(MsgFlags.Command);
            Assert.Equal(PushMsgResult.Error, client.ProcessHandshakeCommand(ref ready));

            // A WELCOME before the HELLO is out of turn too — a valid one (boxed by the server's long-term key to the
            // client's short-term key, which the client has from its construction), which the client would otherwise take;
            // the same WELCOME after the HELLO is the control.
            Assert.Equal(PushMsgResult.Error, WelcomeOutOfTurn(serverKeys, clientKeys, helloFirst: false));
            Assert.Equal(PushMsgResult.Ok, WelcomeOutOfTurn(serverKeys, clientKeys, helloFirst: true));
        }

        private static PushMsgResult WelcomeOutOfTurn(NetMQCertificate serverKeys, NetMQCertificate clientKeys, bool helloFirst)
        {
            var client = new CurveClientMechanism(null!, new Options
            {
                CurvePublicKey = clientKeys.PublicKey,
                CurveSecretKey = clientKeys.SecretKey!,
                CurveServerKey = serverKeys.PublicKey,
            });
            if (helloFirst)
            {
                var hello = new Msg();
                hello.InitEmpty();
                Assert.Equal(PullMsgResult.Ok, client.NextHandshakeCommand(ref hello));
            }

            var clientShortTermKey = (byte[])typeof(CurveClientMechanism)
                .GetField("m_cnPublicKey", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(client)!;
            var nonce = new byte[24];
            System.Text.Encoding.ASCII.GetBytes("WELCOME-").CopyTo(nonce, 0);
            var random = new byte[16];
            new System.Random(5).NextBytes(random);
            random.CopyTo(nonce, 8);
            var plaintext = new byte[128];
            new NetMQCertificate().PublicKey.CopyTo(plaintext, 0); // S', then a cookie the client does not read
            var box = new byte[144];
            using (var welcomeBox = new NaCl.Curve25519XSalsa20Poly1305(serverKeys.SecretKey!, clientShortTermKey))
                welcomeBox.Encrypt(box, plaintext, nonce);
            var welcome = new Msg();
            welcome.InitPool(168);
            welcome.Put(7);
            welcome.Put(System.Text.Encoding.ASCII, "WELCOME", 1);
            random.CopyTo(welcome.Slice(8, 16));
            box.CopyTo(welcome.Slice(24, 144));
            welcome.SetFlags(MsgFlags.Command);
            return client.ProcessHandshakeCommand(ref welcome);
        }
    }
}
