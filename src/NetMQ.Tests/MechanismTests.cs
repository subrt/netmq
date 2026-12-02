using System;
using System.Reflection;
using System.Runtime.Serialization;
using System.Text;
using NetMQ.Core;
using NetMQ.Core.Mechanisms;
using NetMQ.Core.Transports;
using NetMQ.Sockets;
using Xunit;

namespace NetMQ.Tests
{
    public class MechanismTests
    {
        private Msg CreateMsg(string data, int lengthDiff)
        {
            Assert.NotNull(data);
            Assert.True(data.Length > 1);
            var length = data.Length + lengthDiff;
            Assert.True(length > 0);
            Assert.True(length < byte.MaxValue - 1);
            
            var msg = new Msg();
            msg.InitGC(new byte[data.Length + 1], 0, data.Length + 1);
            msg.SetFlags(MsgFlags.Command);
            msg.Put((byte)length);
            msg.Put(Encoding.ASCII, data, 1);
            return msg;
        }

        [Fact]
        public void IsCommandShouldReturnTrueForValidCommand()
        {
            var mechanism = new NullMechanism(null!, null!);
            var msg = CreateMsg("READY", 0);
            Assert.True(mechanism.IsCommand("READY", ref msg));
        }

        [Fact]
        public void IsCommandShouldReturnFalseForInvalidCommand()
        {
            var mechanism = new NullMechanism(null!, null!);
            var msg = CreateMsg("READY", -1);
            Assert.False(mechanism.IsCommand("READY", ref msg));
            msg = CreateMsg("READY", 1);
            Assert.False(mechanism.IsCommand("READY", ref msg));
            // this test case would fail due to an exception being throw (in 4.0.1.10 and prior)
            msg = CreateMsg("READY", 2);
            Assert.False(mechanism.IsCommand("READY", ref msg));
        }

        [Fact]
        public void MechanismReadyShouldHandleNullPeerIdentityWhenRecvIdentityIsEnabled()
        {
#pragma warning disable SYSLIB0050
            var streamEngine = (StreamEngine)FormatterServices.GetUninitializedObject(typeof(StreamEngine));
#pragma warning restore SYSLIB0050
            var options = new Options { RecvIdentity = true, HeartbeatInterval = 0 };
            var session = new RecordingSession();
            var mechanism = new NullMechanism(session, options) { PeerIdentity = null };

            SetPrivateField(streamEngine, "m_options", options);
            SetPrivateField(streamEngine, "m_session", session);
            SetPrivateField(streamEngine, "m_mechanism", mechanism);

            var method = typeof(StreamEngine).GetMethod("MechanismReady", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(method);

            var exception = Record.Exception(() => method!.Invoke(streamEngine, null));
            Assert.Null(exception);
            Assert.Equal(0, session.LastPushedMessageSize);
        }

        [Fact]
        public void ReadyWithNegativePropertyValueLengthShouldNotThrow()
        {
            var mechanism = new NullMechanism(new RecordingSession(), new Options());

            // READY with one property, X-Foo, whose value length is 0xFFFFFFFF
            var command = new byte[]
            {
                5, (byte)'R', (byte)'E', (byte)'A', (byte)'D', (byte)'Y',
                5, (byte)'X', (byte)'-', (byte)'F', (byte)'o', (byte)'o',
                0xff, 0xff, 0xff, 0xff
            };
            var msg = new Msg();
            msg.InitGC(command, 0, command.Length);
            msg.SetFlags(MsgFlags.Command);

            var exception = Record.Exception(() => mechanism.ProcessHandshakeCommand(ref msg));
            Assert.Null(exception);
        }

        [Fact]
        public void CurveServer_MakesItsShortTermKeysOnlyForAHelloThatDecrypts()
        {
            var serverKeys = new NetMQCertificate();
            var clientKeys = new NetMQCertificate();
            var serverOptions = new Options { CurvePublicKey = serverKeys.PublicKey, CurveSecretKey = serverKeys.SecretKey! };
            var clientOptions = new Options
            {
                CurvePublicKey = clientKeys.PublicKey,
                CurveSecretKey = clientKeys.SecretKey!,
                CurveServerKey = serverKeys.PublicKey,
            };
            var strangerOptions = new Options
            {
                CurvePublicKey = clientKeys.PublicKey,
                CurveSecretKey = clientKeys.SecretKey!,
                CurveServerKey = new NetMQCertificate().PublicKey,
            };

            var server = new CurveServerMechanism(null!, serverOptions);
            Assert.True(IsZero(GetPrivateField(server, "m_cnPublicKey")), "a greeting alone must not cost a key pair");

            // A HELLO for another server's key does not decrypt: still no key pair.
            var hello = new Msg();
            hello.InitEmpty();
            Assert.Equal(PullMsgResult.Ok, new CurveClientMechanism(null!, strangerOptions).NextHandshakeCommand(ref hello));
            Assert.Equal(PushMsgResult.Error, server.ProcessHandshakeCommand(ref hello));
            Assert.True(IsZero(GetPrivateField(server, "m_cnPublicKey")));

            // The client that knows the key gets a WELCOME, under a key pair made for it.
            server = new CurveServerMechanism(null!, serverOptions);
            hello.InitEmpty();
            Assert.Equal(PullMsgResult.Ok, new CurveClientMechanism(null!, clientOptions).NextHandshakeCommand(ref hello));
            Assert.Equal(PushMsgResult.Ok, server.ProcessHandshakeCommand(ref hello));
            var welcome = new Msg();
            welcome.InitEmpty();
            Assert.Equal(PullMsgResult.Ok, server.NextHandshakeCommand(ref welcome));
            Assert.False(IsZero(GetPrivateField(server, "m_cnPublicKey")));
            Assert.False(IsZero(GetPrivateField(server, "m_cnSecretKey")));
        }

        private static byte[] GetPrivateField(object instance, string fieldName)
        {
            var field = instance.GetType().GetField(fieldName, BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(field);
            return (byte[])field!.GetValue(instance)!;
        }

        private static bool IsZero(byte[] bytes) => System.Array.TrueForAll(bytes, b => b == 0);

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

        private static void SetPrivateField(object instance, string fieldName, object value)
        {
            var field = instance.GetType().GetField(fieldName, BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(field);
            field!.SetValue(instance, value);
        }

        private sealed class RecordingSession : SessionBase
        {
            public int LastPushedMessageSize { get; private set; } = -1;

            public RecordingSession()
                : base(new IOThread(new Ctx(), 0), false, null!, new Options(), null!)
            {
            }

            public override PushMsgResult PushMsg(ref Msg msg)
            {
                LastPushedMessageSize = msg.Size;
                return PushMsgResult.Ok;
            }
        }

        // this test was used to validate the behavior prior to changing the validation logic in Mechanism.IsCommand
        // [Fact]
        // public void IsCommandShouldThrowWhenLengthByteExceedsSize()
        // {
        //     var mechanism = new NullMechanism(null, null);
        //     var msg = CreateMsg("READY", 2);
        //     Assert.Throws<ArgumentOutOfRangeException>(() => mechanism.IsCommand("READY", ref msg));
        // }        
    }
}
