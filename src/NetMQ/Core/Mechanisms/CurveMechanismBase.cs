using System;
using System.Text;
using NaCl;

namespace NetMQ.Core.Mechanisms
{
    internal abstract class CurveMechanismBase : Mechanism
    {
        // The public keys of small order, as libsodium lists them (has_small_order in x25519_ref10.c): 0, 1, the two
        // points of order 8, p - 1, p and p + 1, compared without the top bit. With any of them X25519 gives an all-zero
        // shared secret whatever the other side's secret key is, and NaCl.Net, like TweetNaCl, does not refuse them —
        // so a box under such a key is under a key everyone knows: a peer that sends one as its key completes a
        // handshake without knowing the other side's public key. libsodium's crypto_box_beforenm fails for them, and
        // libzmq's handshake with it.
        private static readonly byte[][] SmallOrderPoints =
        {
            new byte[32],
            new byte[] { 0x01, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 },
            new byte[]
            {
                0xe0, 0xeb, 0x7a, 0x7c, 0x3b, 0x41, 0xb8, 0xae, 0x16, 0x56, 0xe3, 0xfa, 0xf1, 0x9f, 0xc4, 0x6a,
                0xda, 0x09, 0x8d, 0xeb, 0x9c, 0x32, 0xb1, 0xfd, 0x86, 0x62, 0x05, 0x16, 0x5f, 0x49, 0xb8, 0x00,
            },
            new byte[]
            {
                0x5f, 0x9c, 0x95, 0xbc, 0xa3, 0x50, 0x8c, 0x24, 0xb1, 0xd0, 0xb1, 0x55, 0x9c, 0x83, 0xef, 0x5b,
                0x04, 0x44, 0x5c, 0xc4, 0x58, 0x1c, 0x8e, 0x86, 0xd8, 0x22, 0x4e, 0xdd, 0xd0, 0x9f, 0x11, 0x57,
            },
            Fill(0xec), // p - 1
            Fill(0xed), // p
            Fill(0xee), // p + 1
        };

        private static byte[] Fill(byte first)
        {
            var point = new byte[32];
            point[0] = first;
            for (int i = 1; i < 31; i++)
                point[i] = 0xff;
            point[31] = 0x7f;
            return point;
        }

        /// <summary>
        /// Whether a peer's public key is of small order (see <see cref="SmallOrderPoints"/>): such a key must be refused.
        /// </summary>
        internal static bool HasSmallOrder(ReadOnlySpan<byte> key)
        {
            if (key.Length != 32)
                return true;

            foreach (var point in SmallOrderPoints)
            {
                int difference = (key[31] & 0x7f) ^ point[31];
                for (int i = 0; i < 31; i++)
                    difference |= key[i] ^ point[i];
                if (difference == 0)
                    return true;
            }

            return false;
        }

        protected static byte[] HelloNoncePrefix = Encoding.ASCII.GetBytes("CurveZMQHELLO---");
        protected static byte[] CookieNoncePrefix = Encoding.ASCII.GetBytes("COOKIE--");
        protected static byte[] WelcomeNoncePrefix = Encoding.ASCII.GetBytes("WELCOME-");
        protected static byte[] InitiatieNoncePrefix = Encoding.ASCII.GetBytes("CurveZMQINITIATE");
        protected static byte[] VouchNoncePrefix = Encoding.ASCII.GetBytes("VOUCH---");
        protected static byte[] ReadyNoncePrefix = Encoding.ASCII.GetBytes("CurveZMQREADY---");
        protected static readonly byte[] WelcomeLiteral = Encoding.ASCII.GetBytes("\x07WELCOME");
        protected static readonly byte[] ReadyLiteral = Encoding.ASCII.GetBytes("\x05READY");
        protected static readonly byte[] HelloLiteral = Encoding.ASCII.GetBytes("\x05HELLO");
        protected static readonly byte[] InitiateLiteral = Encoding.ASCII.GetBytes("\x08INITIATE");
        private static readonly byte[] MessageLiteral = Encoding.ASCII.GetBytes("\x07MESSAGE");

        private readonly byte[] m_encodeNoncePrefix;
        private readonly byte[] m_decodeNoncePrefix;

        protected UInt64 m_nonce;
        protected UInt64 m_peerNonce;
        protected Curve25519XSalsa20Poly1305? m_box;

        protected CurveMechanismBase(SessionBase session, Options options,
            string encodeNoncePrefix, string decodeNoncePrefix) : base(session, options)
        {
            m_encodeNoncePrefix = Encoding.ASCII.GetBytes(encodeNoncePrefix);
            m_decodeNoncePrefix = Encoding.ASCII.GetBytes(decodeNoncePrefix);

            if (m_encodeNoncePrefix.Length != 16)
                throw new ArgumentException();

            if (m_decodeNoncePrefix.Length != 16)
                throw new ArgumentException();

            m_nonce = 1;
            m_peerNonce = 1;
        }

        public override void Dispose()
        {
            m_box?.Dispose();
        }

        public override PullMsgResult Encode(ref Msg msg)
        {
            Span<byte> messageNonce = stackalloc byte[Curve25519XSalsa20Poly1305.NonceLength];
            m_encodeNoncePrefix.CopyTo(messageNonce);
            NetworkOrderBitsConverter.PutUInt64(m_nonce, messageNonce.Slice(16));

            byte flags = 0;
            if (msg.HasMore)
                flags |= 0x01;
            if (msg.HasCommand)
                flags |= 0x02;

            Msg plaintext = new Msg();
            plaintext.InitPool(msg.Size + 1);
            plaintext[0] = flags;
            msg.CopyTo(plaintext.Slice(1));

            msg.Close();
            msg.InitPool(16 + Curve25519XSalsa20Poly1305.TagLength + plaintext.Size);

            Assumes.NotNull(m_box);

            m_box.Encrypt(msg.Slice(16), plaintext, messageNonce);
            plaintext.Close();

            MessageLiteral.CopyTo(msg);
            NetworkOrderBitsConverter.PutUInt64(m_nonce, msg.Slice(8));

            m_nonce++;
            return PullMsgResult.Ok;
        }

        public override PushMsgResult Decode(ref Msg msg)
        {
            if (!CheckBasicCommandStructure(ref msg))
                return PushMsgResult.Error;

            int size = msg.Size;

            if (!IsCommand("MESSAGE", ref msg))
                return PushMsgResult.Error;

            if (size < 33) // Size of 16 bytes of command + 16 bytes of MAC + 1 byte for flag
                return PushMsgResult.Error;

            Span<byte> messageNonce = stackalloc byte[Curve25519XSalsa20Poly1305.NonceLength];
            m_decodeNoncePrefix.CopyTo(messageNonce);
            msg.Slice(8,8).CopyTo(messageNonce.Slice(16));

            UInt64 nonce = NetworkOrderBitsConverter.ToUInt64(msg, 8);
            if (nonce <= m_peerNonce)
                return PushMsgResult.Error;

            m_peerNonce = nonce;

            Msg plain = new Msg();
            plain.InitPool(msg.Size - 16 - Curve25519XSalsa20Poly1305.TagLength);

            Assumes.NotNull(m_box);

            var isAuthenticate = m_box.TryDecrypt(plain,msg.Slice(16), messageNonce);

            if (!isAuthenticate)
            {
                plain.Close();
                return PushMsgResult.Error;
            }

            msg.Move(ref plain);

            byte flags = msg[0];
            if ((flags & 0x01) != 0)
                msg.SetFlags(MsgFlags.More);
            if ((flags & 0x02) != 0)
                msg.SetFlags(MsgFlags.Command);

            msg.TrimPrefix(1);

            return PushMsgResult.Ok;
        }
    }
}