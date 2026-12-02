using System;
using System.Reflection;
using System.Text;
using NetMQ.Core;
using NetMQ.Core.Mechanisms;
using NetMQ.Core.Transports;
using NetMQ.Sockets;
using Xunit;

namespace NetMQ.Tests
{
    public class CurveLowOrderKeyTests : IClassFixture<CleanupAfterFixture>
    {
        public CurveLowOrderKeyTests() => NetMQConfig.Cleanup();

        [Fact]
        public void SmallOrderPoints_AreTheKeysWhoseSharedSecretIsZero()
        {
            // Every listed point, with or without the top bit X25519 ignores, gives an all-zero shared secret with any
            // secret key: the list is right. A genuine public key is never on it.
            var scalar = new byte[32];
            new System.Random(7).NextBytes(scalar);
            var points = (byte[][])typeof(CurveMechanismBase)
                .GetField("SmallOrderPoints", BindingFlags.Static | BindingFlags.NonPublic)!.GetValue(null)!;
            Assert.Equal(7, points.Length);
            foreach (var point in points)
            {
                var withTopBit = (byte[])point.Clone();
                withTopBit[31] |= 0x80;
                foreach (var key in new[] { point, withTopBit })
                {
                    Assert.True(CurveMechanismBase.HasSmallOrder(key));
                    Assert.True(System.Array.TrueForAll(NaCl.Curve25519.ScalarMultiplication(scalar, key), b => b == 0));
                }
            }

            for (int i = 0; i < 200; i++)
            {
                NaCl.Curve25519XSalsa20Poly1305.KeyPair(out _, out var publicKey);
                Assert.False(CurveMechanismBase.HasSmallOrder(publicKey));
            }
        }

        [Fact]
        public void CurveServer_RefusesAHelloFromASmallOrderKey()
        {
            // A peer that does not know the server's public key sends C' = 0 and boxes its HELLO under the all-zero
            // shared secret every key gives with it: without the check the server decrypted it, and every box after.
            // The HELLO is built by hand (NetMQ's own client refuses to box under such a key); a genuine C' with the
            // server's key is the control.
            var serverKeys = new NetMQCertificate();
            var serverOptions = new Options { CurvePublicKey = serverKeys.PublicKey, CurveSecretKey = serverKeys.SecretKey! };

            var hello = Hello(new byte[32], new byte[32]);
            Assert.Equal(0, hello[80]); // C' = 0 on the wire
            Assert.Equal(PushMsgResult.Error, new CurveServerMechanism(null!, serverOptions).ProcessHandshakeCommand(ref hello));

            NaCl.Curve25519XSalsa20Poly1305.KeyPair(out var shortTermSecret, out var shortTermPublic);
            var genuine = Hello(shortTermPublic, serverKeys.PublicKey, shortTermSecret);
            Assert.Equal(PushMsgResult.Ok, new CurveServerMechanism(null!, serverOptions).ProcessHandshakeCommand(ref genuine));
        }

        // A CURVE HELLO: [5 HELLO][1 0][72 zero][C'][8-byte nonce][Box[64 zero](C'->S)], boxed with the given short-term
        // secret (any, for C' = 0: the secret is zero whatever it is) against the given server key.
        private static Msg Hello(byte[] clientShortTermKey, byte[] serverKey, byte[]? clientShortTermSecret = null)
        {
            var nonce = new byte[24];
            System.Text.Encoding.ASCII.GetBytes("CurveZMQHELLO---").CopyTo(nonce, 0);
            nonce[23] = 1;
            var box = new byte[80];
            using (var helloBox = new NaCl.Curve25519XSalsa20Poly1305(clientShortTermSecret ?? new NetMQCertificate().SecretKey!, serverKey))
                helloBox.Encrypt(box, new byte[64], nonce);
            var msg = new Msg();
            msg.InitPool(200);
            msg.Put(5);
            msg.Put(System.Text.Encoding.ASCII, "HELLO", 1);
            msg.Slice(6, 2)[0] = 1; // version 1.0
            clientShortTermKey.CopyTo(msg.Slice(80, 32));
            nonce.AsSpan(16).CopyTo(msg.Slice(112, 8));
            box.CopyTo(msg.Slice(120, 80));
            msg.SetFlags(MsgFlags.Command);
            return msg;
        }

        [Fact]
        public void ACurveClientWithoutAServerKey_IsRefusedAtConnect()
        {
            // Without CurveServerKey (its all-zero default) or with one of small order the client would send no HELLO and
            // the connection would only stall: Connect says so instead.
            using var noKey = new DealerSocket();
            noKey.Options.CurveCertificate = new NetMQCertificate();
            Assert.Throws<InvalidException>(() => noKey.Connect("tcp://127.0.0.1:5555"));
            Assert.Throws<InvalidException>(() => noKey.Connect("ipc://curve-server-key-check")); // ipc runs a handshake too

            using var smallOrder = new DealerSocket();
            smallOrder.Options.CurveCertificate = new NetMQCertificate();
            var one = new byte[32];
            one[0] = 1;
            smallOrder.Options.CurveServerKey = one;
            Assert.Throws<InvalidException>(() => smallOrder.Connect("tcp://127.0.0.1:5555"));

            using var genuine = new DealerSocket();
            genuine.Options.CurveCertificate = new NetMQCertificate();
            genuine.Options.CurveServerKey = new NetMQCertificate().PublicKey;
            genuine.Connect("tcp://127.0.0.1:5555"); // nothing listens: it just keeps trying

            // A client that binds is refused the same way: it would stall just as well.
            using var binder = new DealerSocket();
            binder.Options.CurveCertificate = new NetMQCertificate();
            Assert.Throws<InvalidException>(() => binder.BindRandomPort("tcp://127.0.0.1"));
        }

        [Fact]
        public void TheServerKeyCheck_LeavesServersAndInprocAlone()
        {
            // A CURVE server needs no server key, whether it binds or connects (its CurveServerKey stays all-zero).
            using var client = new DealerSocket();
            var serverKeys = new NetMQCertificate();
            client.Options.CurveServerKey = serverKeys.PublicKey;
            client.Options.CurveCertificate = new NetMQCertificate();
            int port = client.BindRandomPort("tcp://127.0.0.1");
            using var server = new DealerSocket();
            server.Options.CurveServer = true;
            server.Options.CurveCertificate = serverKeys;
            server.Connect($"tcp://127.0.0.1:{port}");
            server.SendFrame("from a server that connects");
            Assert.True(client.TryReceiveFrameString(TimeSpan.FromSeconds(10), out var text));
            Assert.Equal("from a server that connects", text);

            // An inproc pipe runs no security handshake: a socket with CURVE keys and no server key still connects there.
            using var binder = new PairSocket();
            binder.Bind("inproc://curve-server-key-check");
            using var connecter = new PairSocket();
            connecter.Options.CurveCertificate = new NetMQCertificate();
            connecter.Connect("inproc://curve-server-key-check");
            connecter.SendFrame("over inproc");
            Assert.True(binder.TryReceiveFrameString(TimeSpan.FromSeconds(10), out text));
            Assert.Equal("over inproc", text);
        }

        [Fact]
        public void CurveClient_WithAServerKeyOfSmallOrder_SendsNoHello()
        {
            var clientKeys = new NetMQCertificate();
            var client = new CurveClientMechanism(null!, new Options
            {
                CurvePublicKey = clientKeys.PublicKey,
                CurveSecretKey = clientKeys.SecretKey!, // CurveServerKey left at its all-zero default
            });
            var hello = new Msg();
            hello.InitEmpty();
            Assert.Equal(PullMsgResult.Error, client.NextHandshakeCommand(ref hello));
        }

        [Fact]
        public void CurveClient_RefusesAWelcomeWithAShortTermKeyOfSmallOrder()
        {
            // Only the server can box a WELCOME (its long-term secret); one with S' = 0 would make the session box's key
            // one everyone knows.
            var serverKeys = new NetMQCertificate();
            var clientKeys = new NetMQCertificate();
            var client = new CurveClientMechanism(null!, new Options
            {
                CurvePublicKey = clientKeys.PublicKey,
                CurveSecretKey = clientKeys.SecretKey!,
                CurveServerKey = serverKeys.PublicKey,
            });
            var hello = new Msg();
            hello.InitEmpty();
            Assert.Equal(PullMsgResult.Ok, client.NextHandshakeCommand(ref hello));
            var clientShortTermKey = PrivateBytes(client, "m_cnPublicKey");

            Msg Welcome(byte[] serverShortTermKey)
            {
                var nonce = new byte[24];
                System.Text.Encoding.ASCII.GetBytes("WELCOME-").CopyTo(nonce, 0);
                var random = new byte[16];
                new System.Random(3).NextBytes(random);
                random.CopyTo(nonce, 8);
                var plaintext = new byte[128];
                serverShortTermKey.CopyTo(plaintext, 0); // S', then a cookie the client does not read
                var box = new byte[144];
                using (var welcomeBox = new NaCl.Curve25519XSalsa20Poly1305(serverKeys.SecretKey!, clientShortTermKey))
                    welcomeBox.Encrypt(box, plaintext, nonce);
                var msg = new Msg();
                msg.InitPool(168);
                msg.Put(7);
                msg.Put(System.Text.Encoding.ASCII, "WELCOME", 1);
                nonce.AsSpan(8).CopyTo(msg.Slice(8, 16));
                box.CopyTo(msg.Slice(24, 144));
                msg.SetFlags(MsgFlags.Command);
                return msg;
            }

            var welcome = Welcome(new byte[32]);
            Assert.Equal(PushMsgResult.Error, client.ProcessHandshakeCommand(ref welcome));

            // The same WELCOME with a genuine S' is taken: the refusal is the key's.
            var control = new CurveClientMechanism(null!, new Options
            {
                CurvePublicKey = clientKeys.PublicKey,
                CurveSecretKey = clientKeys.SecretKey!,
                CurveServerKey = serverKeys.PublicKey,
            });
            hello.InitEmpty();
            Assert.Equal(PullMsgResult.Ok, control.NextHandshakeCommand(ref hello));
            clientShortTermKey = PrivateBytes(control, "m_cnPublicKey");
            var genuine = Welcome(new NetMQCertificate().PublicKey);
            Assert.Equal(PushMsgResult.Ok, control.ProcessHandshakeCommand(ref genuine));
        }

        [Fact]
        public void CurveServer_RefusesAnInitiateWithALongTermKeyOfSmallOrder()
        {
            // A client that knows the server's key sends C = 0 in its INITIATE and boxes its vouch under the all-zero
            // secret (X25519(s', 0) = 0). The INITIATE is the client's own, opened with the server's short-term key,
            // changed, and boxed again; unchanged it is the control.
            var serverKeys = new NetMQCertificate();
            var clientKeys = new NetMQCertificate();
            var serverOptions = new Options
            {
                CurvePublicKey = serverKeys.PublicKey, CurveSecretKey = serverKeys.SecretKey!, SocketType = ZmqSocketType.Router,
            };

            PushMsgResult Initiate(bool smallOrderKey)
            {
                var client = new CurveClientMechanism(null!, new Options
                {
                    CurvePublicKey = clientKeys.PublicKey,
                    CurveSecretKey = clientKeys.SecretKey!,
                    CurveServerKey = serverKeys.PublicKey,
                    SocketType = ZmqSocketType.Dealer,
                });
                var server = new CurveServerMechanism(null!, serverOptions);
                var msg = new Msg();
                msg.InitEmpty();
                Assert.Equal(PullMsgResult.Ok, client.NextHandshakeCommand(ref msg));
                Assert.Equal(PushMsgResult.Ok, server.ProcessHandshakeCommand(ref msg));
                msg.InitEmpty();
                Assert.Equal(PullMsgResult.Ok, server.NextHandshakeCommand(ref msg));
                Assert.Equal(PushMsgResult.Ok, client.ProcessHandshakeCommand(ref msg));
                msg.InitEmpty();
                Assert.Equal(PullMsgResult.Ok, client.NextHandshakeCommand(ref msg));
                if (smallOrderKey)
                {
                    var initiate = msg.Slice();
                    var nonce = new byte[24];
                    System.Text.Encoding.ASCII.GetBytes("CurveZMQINITIATE").CopyTo(nonce, 0);
                    initiate.Slice(105, 8).CopyTo(nonce.AsSpan(16));
                    var boxed = initiate.Slice(113).ToArray();
                    var plaintext = new byte[boxed.Length - 16];
                    using var initiateBox = new NaCl.Curve25519XSalsa20Poly1305(
                        PrivateBytes(server, "m_cnSecretKey"), PrivateBytes(client, "m_cnPublicKey"));
                    Assert.True(initiateBox.TryDecrypt(plaintext, boxed, nonce));

                    System.Array.Clear(plaintext, 0, 32); // C = 0
                    var vouchNonce = new byte[24];
                    System.Text.Encoding.ASCII.GetBytes("VOUCH---").CopyTo(vouchNonce, 0);
                    plaintext.AsSpan(32, 16).CopyTo(vouchNonce.AsSpan(8));
                    var vouch = new byte[64];
                    PrivateBytes(client, "m_cnPublicKey").CopyTo(vouch, 0);
                    serverKeys.PublicKey.CopyTo(vouch, 32);
                    using (var vouchBox = new NaCl.Curve25519XSalsa20Poly1305(new NetMQCertificate().SecretKey!, new byte[32]))
                        vouchBox.Encrypt(plaintext.AsSpan(48, 80), vouch, vouchNonce);
                    initiateBox.Encrypt(initiate.Slice(113), plaintext, nonce);
                }

                return server.ProcessHandshakeCommand(ref msg);
            }

            Assert.Equal(PushMsgResult.Ok, Initiate(smallOrderKey: false));
            Assert.Equal(PushMsgResult.Error, Initiate(smallOrderKey: true));
        }

        private static byte[] PrivateBytes(object instance, string fieldName) =>
            (byte[])instance.GetType().GetField(fieldName, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(instance)!;
    }
}
