using System;
using System.Reflection;
using System.Text;
using NetMQ.Core;
using NetMQ.Core.Mechanisms;
using NetMQ.Core.Transports;
using Xunit;

namespace NetMQ.Tests
{
    public class CurveServerLazyKeyPairTests
    {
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
    }
}
