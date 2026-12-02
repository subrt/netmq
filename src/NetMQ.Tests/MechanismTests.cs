using System.Reflection;
using System.Runtime.Serialization;
using System.Text;
using NetMQ.Core;
using NetMQ.Core.Mechanisms;
using NetMQ.Core.Transports;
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
            var serverOptions = new Options { CurvePublicKey = serverKeys.PublicKey, CurveSecretKey = serverKeys.SecretKey };
            var clientOptions = new Options
            {
                CurvePublicKey = clientKeys.PublicKey,
                CurveSecretKey = clientKeys.SecretKey,
                CurveServerKey = serverKeys.PublicKey,
            };
            var strangerOptions = new Options
            {
                CurvePublicKey = clientKeys.PublicKey,
                CurveSecretKey = clientKeys.SecretKey,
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
            var serverKeys = new NetMQCertificate();
            var serverOptions = new Options { CurvePublicKey = serverKeys.PublicKey, CurveSecretKey = serverKeys.SecretKey };
            var strangerKeys = new NetMQCertificate();
            var stranger = new CurveClientMechanism(null!, new Options
            {
                CurvePublicKey = strangerKeys.PublicKey,
                CurveSecretKey = strangerKeys.SecretKey,
                CurveServerKey = new byte[32],
            });
            SetPrivateField(stranger, "m_cnPublicKey", new byte[32]); // C' = 0
            SetPrivateField(stranger, "m_serverKey", new byte[32]);   // its HELLO box: X25519(c', 0) = 0, as X25519(s, 0)

            var hello = new Msg();
            hello.InitEmpty();
            Assert.Equal(PullMsgResult.Ok, stranger.NextHandshakeCommand(ref hello));
            var server = new CurveServerMechanism(null!, serverOptions);
            Assert.Equal(PushMsgResult.Error, server.ProcessHandshakeCommand(ref hello));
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
