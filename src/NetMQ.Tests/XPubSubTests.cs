using System;
using System.Linq;
using System.Threading;
using Xunit;
using NetMQ.Sockets;

// ReSharper disable ExceptionNotDocumented

namespace NetMQ.Tests
{
    public class XPubSubTests : IClassFixture<CleanupAfterFixture>
    {
        public XPubSubTests() => NetMQConfig.Cleanup();

        [Fact]
        public void TopicPubSub()
        {
            using (var pub = new XPublisherSocket())
            using (var sub = new XSubscriberSocket())
            {
                var port = pub.BindRandomPort("tcp://127.0.0.1");
                sub.Connect("tcp://127.0.0.1:" + port);
                sub.SendFrame(new byte[] { 1, (byte)'A' });

                // let the subscriber connect to the publisher before sending a message
                Thread.Sleep(500);

                var msg = pub.ReceiveFrameBytes();
                Assert.Equal(2, msg.Length);
                Assert.Equal(1, msg[0]);
                Assert.Equal((int)'A', msg[1]);

                pub.SendMoreFrame("A");
                pub.SendFrame("Hello");


                Assert.Equal("A", sub.ReceiveFrameString(out bool more));
                Assert.True(more);

                Assert.Equal("Hello", sub.ReceiveFrameString(out more));
                Assert.False(more);
            }
        }

        [Fact]
        public void Census()
        {
            using (var pub = new XPublisherSocket())
            using (var sub = new XSubscriberSocket())
            {
                var port = pub.BindRandomPort("tcp://127.0.0.1");

                sub.Connect("tcp://127.0.0.1:" + port);
                sub.SendFrame("Message from subscriber");

                // let the subscriber connect to the publisher before sending a message
                Thread.Sleep(500);

                var txt = pub.ReceiveFrameString();
                Assert.Equal("Message from subscriber", txt);

                sub.SendFrame(new byte[] { });

                var msg = pub.ReceiveFrameBytes();
                Assert.True(msg.Length == 0);
            }
        }

        [Fact]
        public void SimplePubSub()
        {
            using (var pub = new XPublisherSocket())
            using (var sub = new XSubscriberSocket())
            {
                var port = pub.BindRandomPort("tcp://127.0.0.1");
                sub.Connect("tcp://127.0.0.1:" + port);
                sub.SendFrame(new byte[] { 1 });

                // let the subscriber connect to the publisher before sending a message
                Thread.Sleep(500);

                pub.SendFrame("Hello");

                Assert.Equal("Hello", sub.ReceiveFrameString(out bool more));
                Assert.False(more);
            }
        }

        [Fact]
        public void NotSubscribed()
        {
            using (var pub = new XPublisherSocket())
            using (var sub = new XSubscriberSocket())
            {
                var port = pub.BindRandomPort("tcp://127.0.0.1");
                sub.Connect("tcp://127.0.0.1:" + port);

                // let the subscriber connect to the publisher before sending a message
                Thread.Sleep(500);

                pub.SendFrame("Hello");

                Assert.False(sub.TrySkipFrame());
            }
        }

        /// <summary>
        /// This test trying to reproduce bug #45 NetMQ.zmq.Utils.Realloc broken!
        /// </summary>
        [Fact]
        public void MultipleSubscriptions()
        {
            using (var pub = new XPublisherSocket())
            using (var sub = new XSubscriberSocket())
            {
                var port = pub.BindRandomPort("tcp://127.0.0.1");
                sub.Connect("tcp://127.0.0.1:" + port);

                sub.SendFrame(new byte[] { 1, (byte)'C' });
                sub.SendFrame(new byte[] { 1, (byte)'B' });
                sub.SendFrame(new byte[] { 1, (byte)'A' });
                sub.SendFrame(new byte[] { 1, (byte)'D' });
                sub.SendFrame(new byte[] { 1, (byte)'E' });

                Thread.Sleep(500);

                sub.SendFrame(new byte[] { 0, (byte)'C' });
                sub.SendFrame(new byte[] { 0, (byte)'B' });
                sub.SendFrame(new byte[] { 0, (byte)'A' });
                sub.SendFrame(new byte[] { 0, (byte)'D' });
                sub.SendFrame(new byte[] { 0, (byte)'E' });

                Thread.Sleep(500);
            }
        }

        [Fact]
        public void MultipleSubscribers()
        {
            using (var pub = new XPublisherSocket())
            using (var sub = new XSubscriberSocket())
            using (var sub2 = new XSubscriberSocket())
            {
                var port = pub.BindRandomPort("tcp://127.0.0.1");

                sub.Connect("tcp://127.0.0.1:" + port);
                sub.SendFrame(new byte[] { 1, (byte)'A' });
                sub.SendFrame(new byte[] { 1, (byte)'A', (byte)'B' });
                sub.SendFrame(new byte[] { 1, (byte)'B' });
                sub.SendFrame(new byte[] { 1, (byte)'C' });

                sub2.Connect("tcp://127.0.0.1:" + port);
                sub2.SendFrame(new byte[] { 1, (byte)'A' });
                sub2.SendFrame(new byte[] { 1, (byte)'A', (byte)'B' });
                sub2.SendFrame(new byte[] { 1, (byte)'C' });

                Thread.Sleep(500);

                pub.SendMoreFrame("AB");
                pub.SendFrame("1");

                // First subscriber is expected to receive the message
                Assert.Equal("AB", sub.ReceiveMultipartStrings().First());

                // Second subscriber is expected to receive the message
                Assert.Equal("AB", sub2.ReceiveMultipartStrings().First());
            }
        }

        [Fact]
        public void MultiplePublishers()
        {
            using (var pub = new XPublisherSocket())
            using (var pub2 = new XPublisherSocket())
            using (var sub = new XSubscriberSocket())
            using (var sub2 = new XSubscriberSocket())
            {
                var port = pub.BindRandomPort("tcp://127.0.0.1");
                var port2 = pub2.BindRandomPort("tcp://127.0.0.1");

                // see comments below why verbose option is needed in this test
                pub.Options.XPubVerbose = true;
                pub2.Options.XPubVerbose = true;

                sub.Connect("tcp://127.0.0.1:" + port);
                sub.Connect("tcp://127.0.0.1:" + port2);

                sub2.Connect("tcp://127.0.0.1:" + port);
                sub2.Connect("tcp://127.0.0.1:" + port2);

                // should subscribe to both
                sub.SendFrame(new byte[] { 1, (byte)'A' });
                sub2.SendFrame(new byte[] { 1, (byte)'A' });

                Thread.Sleep(500);

                var msg = pub.ReceiveFrameString();
                Assert.Equal(2, msg.Length);
                Assert.Equal(1, msg[0]);
                Assert.Equal('A', msg[1]);

                var msg2 = pub2.ReceiveFrameBytes();
                Assert.Equal(2, msg2.Length);
                Assert.Equal(1, msg2[0]);
                Assert.Equal((int)'A', msg2[1]);


                // Next two blocks (pub(2).Receive) will hang without XPub verbose option:
                // sub and sub2 both have sent `.Send(new byte[] { 1, (byte)'A' });` messages
                // which are the same, so XPub will discard the second message for .Receive()
                // because it is normally used to pass topics upstream.
                // (un)subs are done in XPub.cs at line 150-175, quote:
                // >> If the subscription is not a duplicate, store it so that it can be
                // >> passed to used on next recv call.
                // For verbose:
                // >> If true, send all subscription messages upstream, not just unique ones

                // These options must be set before sub2.Send(new byte[] { 1, (byte)'A' });
                // pub.Options.XPubVerbose = true;
                // pub2.Options.XPubVerbose = true;
                // Note that resending sub2.Send(..) here wont help because XSub won't resent existing subs to XPub - quite sane behavior
                // Comment out the verbose options and the next 8 lines and the test will
                // still pass, even with non-unique messages from subscribers (see the bottom of the test)

                msg = pub.ReceiveFrameString();
                Assert.Equal(2, msg.Length);
                Assert.Equal(1, msg[0]);
                Assert.Equal('A', msg[1]);

                msg2 = pub2.ReceiveFrameBytes();
                Assert.Equal(2, msg2.Length);
                Assert.Equal(1, msg2[0]);
                Assert.Equal((int)'A', msg2[1]);


                pub.SendMoreFrame("A");
                pub.SendFrame("Hello from the first publisher");

                Assert.Equal("A", sub.ReceiveFrameString(out bool more));
                Assert.True(more);
                Assert.Equal("Hello from the first publisher", sub.ReceiveFrameString(out more));
                Assert.False(more);
                // this returns the result of the latest
                // connect - address2, not the source of the message
                // This is documented here: http://api.zeromq.org/3-2:zmq-getsockopt
                //var ep = sub2.Options.LastEndpoint;
                //Assert.Equal(address, ep);

                // same for sub2
                Assert.Equal("A", sub2.ReceiveFrameString(out more));
                Assert.True(more);
                Assert.Equal("Hello from the first publisher", sub2.ReceiveFrameString(out more));
                Assert.False(more);


                pub2.SendMoreFrame("A");
                pub2.SendFrame("Hello from the second publisher");

                Assert.Equal("A", sub.ReceiveFrameString(out more));
                Assert.True(more);

                Assert.Equal("Hello from the second publisher", sub.ReceiveFrameString(out more));
                Assert.False(more);
                Assert.Equal("tcp://127.0.0.1:" + port2, sub2.Options.LastEndpoint);


                // same for sub2
                Assert.Equal("A", sub2.ReceiveFrameString(out more));
                Assert.True(more);
                Assert.Equal("Hello from the second publisher", sub2.ReceiveFrameString(out more));
                Assert.False(more);

                // send both to address and address2
                sub.SendFrame("Message from subscriber");
                sub2.SendFrame("Message from subscriber 2");

                // Each publisher receives one message from each subscriber, but TCP delivery
                // order between two independent connections is non-deterministic.  Collect
                // both messages first, then assert the unordered set.
                var pubMessages = new[] { pub.ReceiveFrameString(), pub.ReceiveFrameString() };
                Assert.Contains("Message from subscriber", pubMessages);
                Assert.Contains("Message from subscriber 2", pubMessages);

                // Does not hang even though is the same as above, but the first byte is not 1 or 0.
                // Won't hang even when messages are equal
                var pub2Messages = new[] { pub2.ReceiveFrameString(), pub2.ReceiveFrameString() };
                Assert.Contains("Message from subscriber", pub2Messages);
                Assert.Contains("Message from subscriber 2", pub2Messages);
            }
        }

        [Fact]
        public void Unsubscribe()
        {
            using (var pub = new XPublisherSocket())
            using (var sub = new XSubscriberSocket())
            {
                var port = pub.BindRandomPort("tcp://127.0.0.1");
                sub.Connect("tcp://127.0.0.1:" + port);
                sub.SendFrame(new byte[] { 1, (byte)'A' });

                // let the subscriber connect to the publisher before sending a message
                Thread.Sleep(500);

                pub.SendMoreFrame("A");
                pub.SendFrame("Hello");


                Assert.Equal("A", sub.ReceiveFrameString(out bool more));
                Assert.True(more);

                Assert.Equal("Hello", sub.ReceiveFrameString(out more));
                Assert.False(more);

                sub.SendFrame(new byte[] { 0, (byte)'A' });

                Thread.Sleep(500);

                pub.SendMoreFrame("A");
                pub.SendFrame("Hello");

                Assert.False(sub.TryReceiveFrameString(out string? str));
                Assert.Null(str);
            }
        }

        [Fact]
        public void Manual()
        {
            using (var pub = new XPublisherSocket())
            using (var sub = new XSubscriberSocket())
            {
                pub.Bind("inproc://manual");
                pub.Options.ManualPublisher = true;

                sub.Connect("inproc://manual");

                sub.SendFrame(new byte[] { 1, (byte)'A' });
                var subscription = pub.ReceiveFrameBytes();

                Assert.Equal((byte)'A', subscription[1]);

                pub.Subscribe("B");
                pub.SendFrame("A");
                pub.SendFrame("B");

                Assert.Equal("B", sub.ReceiveFrameString());
            }
        }

        /// <summary>
        /// Verifies that calling Send between receiving a subscription and calling Subscribe
        /// does not clear m_lastPipe, so Subscribe still applies to the correct pipe.
        /// This was a race condition bug where XSend unconditionally set m_lastPipe = null.
        /// </summary>
        [Fact]
        public void ManualSubscribeAfterSend()
        {
            using (var pub = new XPublisherSocket())
            using (var sub = new XSubscriberSocket())
            {
                pub.Bind("inproc://manual-subscribe-after-send");
                pub.Options.ManualPublisher = true;

                sub.Connect("inproc://manual-subscribe-after-send");

                sub.SendFrame(new byte[] { 1, (byte)'A' });
                var subscription = pub.ReceiveFrameBytes();

                Assert.Equal((byte)'A', subscription[1]);

                // Send a message BEFORE calling Subscribe.
                // Previously this cleared m_lastPipe, causing Subscribe to fail silently.
                pub.SendFrame("A");

                // Subscribe must still work and apply to the correct pipe.
                pub.Subscribe(subscription.Skip(1).ToArray());

                // The subscriber should now receive messages on topic "A".
                pub.SendFrame("A");

                Assert.Equal("A", sub.ReceiveFrameString());
            }
        }

        [Theory]
        [InlineData(true, false)]
        [InlineData(false, true)]
        public void EmptyMessageFromSubscriberIsReceived(bool manual, bool broadcast)
        {
            using (var pub = new XPublisherSocket())
            using (var sub = new XSubscriberSocket())
            {
                var port = pub.BindRandomPort("tcp://127.0.0.1");
                pub.Options.ManualPublisher = manual;
                pub.Options.XPubBroadcast = broadcast;

                sub.Connect("tcp://127.0.0.1:" + port);

                sub.SendFrameEmpty();
                sub.SendFrame("A");

                Assert.True(pub.TryReceiveFrameBytes(TimeSpan.FromSeconds(5), out byte[]? empty));
                Assert.Empty(empty);

                Assert.True(pub.TryReceiveFrameString(TimeSpan.FromSeconds(5), out string? message));
                Assert.Equal("A", message);
            }
        }

        [Fact]
        public void WelcomeMessage()
        {
            using (var pub = new XPublisherSocket())
            using (var sub = new SubscriberSocket())
            {
                pub.Bind("inproc://welcome");
                pub.SetWelcomeMessage("W");

                sub.Subscribe("W");
                sub.Connect("inproc://welcome");

                var subscription = pub.ReceiveFrameBytes();

                Assert.Equal((byte)'W', subscription[1]);

                Assert.Equal("W", sub.ReceiveFrameString());
            }
        }

        [Fact]
        public void ClearWelcomeMessage()
        {
            using (var pub = new XPublisherSocket())
            using (var sub = new SubscriberSocket())
            {
                pub.Bind("inproc://welcome");
                pub.SetWelcomeMessage("W");
                pub.ClearWelcomeMessage();

                sub.Subscribe("W");
                sub.Connect("inproc://welcome");

                var subscription = pub.ReceiveFrameBytes();

                Assert.Equal( (byte)'W', subscription[1]);

                Assert.False(sub.TrySkipFrame());
            }
        }

        [Fact]
        public void BroadcastEnabled()
        {
            using (var pub = new XPublisherSocket())
            using (var sub1 = new XSubscriberSocket())
            using (var sub2 = new XSubscriberSocket())
            {
                pub.Bind("inproc://manual");
                pub.Options.XPubBroadcast = true;

                sub1.Connect("inproc://manual");
                sub2.Connect("inproc://manual");

                sub1.SendFrame(new byte[] {1, (byte) 'A'});
                sub2.SendFrame(new byte[] {1, (byte) 'A'});

                var payload = new[] {(byte) 42};

                var msg = new Msg();
                msg.InitEmpty();

                // add prefix 2 to the topic, this indicates a broadcast message and it will not be sent to sub1
                sub1.SendFrame(new byte[] {2, (byte) 'A'}, true);
                sub1.SendFrame(new[] {(byte) 42});
                var subscription = pub.ReceiveFrameBytes();
                var topic = pub.ReceiveFrameBytes();
                var message = pub.ReceiveFrameBytes();

                Assert.Equal(2, topic[0]);
                // we must skip the first byte if we have detected a broadcast message
                // the sender of this message is already marked for exclusion
                // but the match logic in Send should work with normal topic.
                topic = topic.Skip(1).ToArray();

                pub.SendFrame(topic, true);
                pub.SendFrame(message);
                var broadcast2 = sub2.ReceiveFrameBytes();
                Assert.True(broadcast2[0] == 65);
                broadcast2 = sub2.ReceiveFrameBytes();
                Assert.True(broadcast2.SequenceEqual(payload));
                // this message SHOULD NOT be resent to sub1
                var received = sub1.TryReceive(ref msg, System.TimeSpan.FromMilliseconds(500));
                Assert.False(received);
            }
        }

        [Fact]
        public void BroadcastDisabled()
        {
            using (var pub = new XPublisherSocket())
            using (var sub1 = new XSubscriberSocket())
            using (var sub2 = new XSubscriberSocket())
            {
                pub.Bind("inproc://manual");
                pub.Options.XPubBroadcast = false;

                sub1.Connect("inproc://manual");
                sub2.Connect("inproc://manual");

                Thread.Sleep(50);

                sub1.SendFrame(new byte[] { 1, (byte)'A' });
                sub2.SendFrame(new byte[] { 1, (byte)'A' });

                var payload = new[] { (byte)42 };

                sub1.SendFrame(new[] { (byte)'A' }, true);
                sub1.SendFrame(new[] { (byte)42 });
                var subscription = pub.ReceiveFrameBytes();
                var topic = pub.ReceiveFrameBytes();
                var message = pub.ReceiveFrameBytes();

                pub.SendFrame(topic, true);
                pub.SendFrame(message);
                var broadcast2 = sub2.ReceiveFrameBytes();
                Assert.True(broadcast2[0] == 65);
                broadcast2 = sub2.ReceiveFrameBytes();
                Assert.True(broadcast2.SequenceEqual(payload));
                // sub1 should receive a message normally
                var broadcast1 = sub1.ReceiveFrameBytes();
                Assert.True(broadcast1[0] == 65);
                broadcast1 = sub1.ReceiveFrameBytes();
                Assert.True(broadcast1.SequenceEqual(payload));
            }
        }


        [Fact]
        public void CouldTrackSubscriberIdentityInXPubSocket() {
            using (var pub = new XPublisherSocket())
            using (var sub1 = new XSubscriberSocket())
            using (var sub2 = new XSubscriberSocket()) {
                pub.Bind("inproc://manual");
                pub.Options.ManualPublisher = true;

                sub1.Connect("inproc://manual");
                sub2.Connect("inproc://manual");

                Thread.Sleep(50);

                sub1.SendFrame(new byte[] { 1, (byte)'A' });

                var identity1 = new byte[] { 1 };
                var identity2 = new byte[] { 2 };

                sub1.SendFrame(new[] { (byte)'A' }, true);
                sub1.SendFrame(new[] { (byte)42 });
                var subscription = pub.ReceiveFrameBytes();
                // NB Identity must be set before pub.Subscribe/Unsubscribe/Send, because these operations clear a private field with last subscriber

                // set identity to sub1
                pub.Options.Identity = identity1;

                Assert.True(identity1.SequenceEqual(pub.Options.Identity), "Cannot read identity that was just set");

                pub.Subscribe(subscription);

                Assert.True(identity1.SequenceEqual(pub.Options.Identity), "Identity must be kept after Subscribe/Unsubscribe/Send operations (which clear m_lastPipe)");

                var topic = pub.ReceiveFrameBytes();
                var message = pub.ReceiveFrameBytes();

                sub2.SendFrame(new byte[] { 1, (byte)'A' });
                sub2.SendFrame(new[] { (byte)'A' }, true);
                sub2.SendFrame(new[] { (byte)43 });

                subscription = pub.ReceiveFrameBytes();
                // Id of sub2 is not set yet
                Assert.Null(pub.Options.Identity);
                pub.Options.Identity = identity2;
                Assert.True(identity2.SequenceEqual(pub.Options.Identity), "Cannot read identity that was just set");

                pub.Subscribe(subscription);

                Assert.True(identity2.SequenceEqual(pub.Options.Identity), "Identity must be kept after Subscribe/Unsubscribe/Send operations (which clear m_lastPipe)");

                topic = pub.ReceiveFrameBytes();
                message = pub.ReceiveFrameBytes();

                sub1.SendFrame(new[] { (byte)'A' }, true);
                sub1.SendFrame(new[] { (byte)44 });
                topic = pub.ReceiveFrameBytes();
                message = pub.ReceiveFrameBytes();
                Assert.True(identity1.SequenceEqual(pub.Options.Identity), "Identity option must be set to the identity of sub1 here");


                sub2.SendFrame(new[] { (byte)'A' }, true);
                sub2.SendFrame(new[] { (byte)45 });
                topic = pub.ReceiveFrameBytes();
                message = pub.ReceiveFrameBytes();
                Assert.True(identity2.SequenceEqual(pub.Options.Identity), "Identity option must be set to the identity of sub2 here");
            }
        }

        /// <summary>
        /// A peer can subscribe and leave before its subscription is received. Its pipe is
        /// terminated by then and must not be subscribed: nothing would ever remove it.
        /// </summary>
        [Fact]
        public void ManualSubscribeAfterThePeerHasLeft()
        {
            using (var pub = new XPublisherSocket())
            {
                pub.Bind("inproc://manual-subscribe-after-the-peer-has-left");
                pub.Options.ManualPublisher = true;

                using (var sub = new XSubscriberSocket())
                {
                    sub.Connect("inproc://manual-subscribe-after-the-peer-has-left");
                    sub.SendFrame(new byte[] { 1, (byte)'A' });

                    // The subscription is queued, not received.
                    Assert.True(pub.Poll(PollEvents.PollIn, System.TimeSpan.FromSeconds(5)).HasIn());
                }

                // Let the publisher process the end of the peer's pipe.
                Assert.True(SpinWait.SpinUntil(() => pub.HasIn && AttachedPipes(pub) == 0, System.TimeSpan.FromSeconds(5)));

                var subscription = pub.ReceiveFrameBytes();
                Assert.Equal(new byte[] { 1, (byte)'A' }, subscription);

                // There is no peer to subscribe, as when it leaves after its subscription is received.
                Assert.Throws<InvalidException>(() => pub.Subscribe(subscription.Skip(1).ToArray()));
                Assert.Equal(0, SubscribedPipes(pub, "A"));
            }
        }

        /// <summary>
        /// A manual XPUB holds at most its receive high-water mark of messages for the user; past it the peer's pipe and
        /// TCP push back. It held every message its peers sent until the user received it, so a peer that sent faster
        /// than the user received grew the socket without limit. What arrives arrives in order; an XSUB sender drops what
        /// does not fit its full pipe, as it always does (it sends upstream through a distributor, as libzmq's does),
        /// while a TCP peer's session just stops reading.
        /// </summary>
        [Fact]
        public void ManualPendingMessagesAreBoundedByTheReceiveHighWatermark()
        {
            const int Count = 10000;
            using (var pub = new XPublisherSocket())
            using (var sub = new XSubscriberSocket())
            {
                pub.Options.ManualPublisher = true;
                pub.Bind("inproc://manual-pending-bounded");
                sub.Connect("inproc://manual-pending-bounded");

                var sender = new Thread(() =>
                {
                    for (var i = 0; i < Count; i++)
                        sub.SendFrame(Numbered(i)); // never an (un)subscription: an XSUB drops an unsubscription it has no subscription for
                });
                sender.Start();

                // Let the socket process its commands for a while without receiving: each pass read every pipe into the
                // pending queue.
                var until = System.DateTime.UtcNow.AddMilliseconds(500);
                while (System.DateTime.UtcNow < until)
                {
                    pub.Poll(PollEvents.PollIn, System.TimeSpan.FromMilliseconds(10));
                }

                Assert.True(PendingMessages(pub) <= pub.Options.ReceiveHighWatermark, $"pending {PendingMessages(pub)}");

                var received = 0;
                var last = -1;
                while (pub.TryReceiveFrameBytes(System.TimeSpan.FromSeconds(1), out var frame))
                {
                    var number = System.BitConverter.ToInt32(frame, 1);
                    Assert.True(number > last, $"{number} after {last}");
                    last = number;
                    received++;
                }

                Assert.True(sender.Join(System.TimeSpan.FromSeconds(10)));

                // More than was pending at the bound: what stayed in the pipe was read on as the user received.
                Assert.True(received > pub.Options.ReceiveHighWatermark, $"received {received}");
            }
        }

        /// <summary>
        /// A manual XPUB driven by a poller, one message per event: when only a pipe whose reading stopped at the bound
        /// holds messages, the socket must still report itself readable (HasIn reads on), or the rest is never read.
        /// A raw ZMTP peer over TCP: its writes block instead of dropping, so every message must arrive, in order.
        /// </summary>
        [Fact]
        public void ManualPendingMessagesAreReadOnByAPollerOneMessageAtATime()
        {
            const int Count = 5000;
            using (var pub = new XPublisherSocket())
            using (var poller = new NetMQPoller { pub })
            {
                pub.Options.ManualPublisher = true;
                pub.Options.ReceiveHighWatermark = 50;
                var port = pub.BindRandomPort("tcp://127.0.0.1");

                var received = new System.Collections.Generic.List<int>();
                var done = new ManualResetEventSlim();
                pub.ReceiveReady += (s, e) =>
                {
                    if (e.Socket.TryReceiveFrameBytes(out var frame))
                    {
                        received.Add(System.BitConverter.ToInt32(frame, 1));
                        if (received.Count == Count)
                            done.Set();
                    }
                };
                poller.RunAsync();

                using (var tcp = new System.Net.Sockets.TcpClient())
                {
                    tcp.Connect("127.0.0.1", port);
                    var stream = tcp.GetStream();
                    var greeting = new byte[64];
                    greeting[0] = 0xFF;
                    greeting[9] = 0x7F;
                    greeting[10] = 3; // ZMTP 3.0
                    System.Text.Encoding.ASCII.GetBytes("NULL", 0, 4, greeting, 12);
                    stream.Write(greeting, 0, greeting.Length);
                    var ready = new System.IO.MemoryStream();
                    ready.WriteByte(5);
                    ready.Write(System.Text.Encoding.ASCII.GetBytes("READY"), 0, 5);
                    ready.WriteByte(11);
                    ready.Write(System.Text.Encoding.ASCII.GetBytes("Socket-Type"), 0, 11);
                    ready.Write(new byte[] { 0, 0, 0, 3 }, 0, 4);
                    ready.Write(System.Text.Encoding.ASCII.GetBytes("SUB"), 0, 3);
                    var command = ready.ToArray();
                    stream.Write(new byte[] { 0x04, (byte)command.Length }, 0, 2);
                    stream.Write(command, 0, command.Length);

                    var frames = new System.IO.MemoryStream();
                    for (var i = 0; i < Count; i++)
                    {
                        frames.WriteByte(0); // a short frame, no more parts
                        frames.WriteByte(5);
                        var body = Numbered(i);
                        frames.Write(body, 0, body.Length);
                    }

                    var bytes = frames.ToArray();
                    stream.Write(bytes, 0, bytes.Length);

                    Assert.True(done.Wait(System.TimeSpan.FromSeconds(15)), $"received {received.Count} of {Count}");
                }

                poller.Stop();
                Assert.Equal(Enumerable.Range(0, Count), received);
            }
        }

        private static byte[] Numbered(int i)
        {
            var bytes = new byte[5];
            bytes[0] = (byte)'m';
            System.BitConverter.GetBytes(i).CopyTo(bytes, 1);
            return bytes;
        }

        private static int PendingMessages(XPublisherSocket pub)
        {
            var pending = pub.SocketHandle.GetType().GetField("m_pendingMessages", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(pub.SocketHandle)!;
            return (int)pending.GetType().GetProperty("Count")!.GetValue(pending)!;
        }

        private static int AttachedPipes(XPublisherSocket pub)
        {
            var distribution = PrivateField<NetMQ.Core.Patterns.Utils.Distribution>(pub.SocketHandle, "m_distribution");
            return PrivateField<System.Collections.Generic.List<NetMQ.Core.Pipe>>(distribution, "m_pipes").Count;
        }

        private static int SubscribedPipes(XPublisherSocket pub, string topic)
        {
            var subscriptions = PrivateField<NetMQ.Core.Patterns.Utils.MultiTrie>(pub.SocketHandle, "m_subscriptions");
            var count = 0;
            subscriptions.Match(System.Text.Encoding.ASCII.GetBytes(topic), (pipe, data, size, arg) => count++, null);
            return count;
        }

        private static T PrivateField<T>(object instance, string name)
        {
            var field = instance.GetType().GetField(name, System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);
            Assert.NotNull(field);
            return (T)field!.GetValue(instance)!;
        }
    }
}
