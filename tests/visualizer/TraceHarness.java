package bgu.spl.net.srv;

import bgu.spl.net.api.StompMessagingProtocol;
import bgu.spl.net.impl.stomp.StompEncoderDecoder;
import bgu.spl.net.trace.EventTracer;
import bgu.spl.net.trace.TraceContext;
import bgu.spl.net.trace.TraceInputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketOption;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.channels.spi.SelectorProvider;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Deterministic transport fixtures: TCP writes alone cannot prescribe read boundaries. */
public class TraceHarness {
    static void check(boolean value, String reason) { if (!value) throw new AssertionError(reason); }
    static class Protocol implements StompMessagingProtocol<String> {
        final List<String> messages = new ArrayList<>();
        public void start(int id, Connections<String> c) {}
        public void process(String message) { messages.add(message); }
        public boolean shouldTerminate() { return false; }
    }
    static class Channel extends SocketChannel {
        final ArrayDeque<byte[]> reads = new ArrayDeque<>();
        final ByteArrayOutputStream written = new ByteArrayOutputStream();
        Channel() { super(SelectorProvider.provider()); }
        void chunk(String s) { reads.add(s.getBytes(StandardCharsets.UTF_8)); }
        @Override public int read(ByteBuffer dst) { if(reads.isEmpty())return 0;byte[] b=reads.remove();dst.put(b);return b.length; }
        @Override public long read(ByteBuffer[] d,int o,int n) {return read(d[o]);}
        @Override public int write(ByteBuffer src) {int n=Math.min(7,src.remaining());for(int i=0;i<n;i++)written.write(src.get());return n;}
        @Override public long write(ByteBuffer[] s,int o,int n){return write(s[o]);}
        @Override protected void implCloseSelectableChannel() {}
        @Override protected void implConfigureBlocking(boolean b) {}
        @Override public SocketChannel bind(SocketAddress a){return this;}
        @Override public <T> SocketChannel setOption(SocketOption<T> n,T v){return this;}
        @Override public <T> T getOption(SocketOption<T> n){return null;}
        @Override public Set<SocketOption<?>> supportedOptions(){return Collections.emptySet();}
        @Override public SocketChannel shutdownInput(){return this;}
        @Override public SocketChannel shutdownOutput(){return this;}
        @Override public Socket socket(){return null;}
        @Override public boolean isConnected(){return true;}
        @Override public boolean isConnectionPending(){return false;}
        @Override public boolean connect(SocketAddress a){return true;}
        @Override public boolean finishConnect(){return true;}
        @Override public SocketAddress getRemoteAddress(){return null;}
        @Override public SocketAddress getLocalAddress(){return null;}
    }
    public static void main(String[] args) throws Exception {
        EventTracer.start("reactor");
        if(args.length>0 && args[0].equals("overflow")) {
            for(int i=0;i<20000;i++) EventTracer.event("test.observed", "TraceHarness", TraceContext.connection(1), "i", i);
            EventTracer.stop("test_complete");System.out.println("PASS overflow application completed");return;
        }
        Channel socket = new Channel(); Protocol protocol = new Protocol();
        NonBlockingConnectionHandler<String> handler = new NonBlockingConnectionHandler<>(new StompEncoderDecoder(),protocol,socket,null);
        handler.traceConnection(41);
        socket.chunk("SEND\ndestination:/a\n\npar");
        handler.continueRead().run();check(protocol.messages.isEmpty(),"partial read decoded a frame");
        socket.chunk("tial\0SUBSCRIBE\nid:5\ndestination:/a\n\n\0SEND\ndestination:/a\n\nth");
        handler.continueRead().run();check(protocol.messages.size()==2,"complete-plus-partial read");
        socket.chunk("ird\0");handler.continueRead().run();check(protocol.messages.size()==3,"fragment completion");
        socket.chunk("SEND\ndestination:/a\n\none\0SEND\ndestination:/a\n\ntwo\0");
        handler.continueRead().run();check(protocol.messages.size()==5,"multiple complete frames in one read");

        TraceContext delivery=TraceContext.connection(1).command(1,"alice","/a").recipient(41);
        String output="MESSAGE\nsubscription:5\ndestination:/a\nmessage-id:1\n\nbody";
        try(EventTracer.Scope ignored=EventTracer.scope(delivery)){handler.send(output);}
        handler.continueWrite();check(socket.written.size()==7,"fixture did not force partial write");
        for(int i=0;i<30;i++)handler.continueWrite();
        check(new String(socket.written.toByteArray(),StandardCharsets.UTF_8).equals(output+"\0"),"wire bytes changed");
        check(EventTracer.current().commandId==null,"context escaped scope");

        ActorThreadPool pool=new ActorThreadPool(2);Object actor=new Object(),other=new Object();
        CountDownLatch started=new CountDownLatch(1), release=new CountDownLatch(1), independent=new CountDownLatch(1), done=new CountDownLatch(2);
        List<Integer> order=Collections.synchronizedList(new ArrayList<>());
        pool.submit(actor,EventTracer.task(TraceContext.connection(51),"test_first",()->{started.countDown();try{release.await(2,TimeUnit.SECONDS);}catch(InterruptedException e){throw new RuntimeException(e);}order.add(1);done.countDown();}));
        check(started.await(2,TimeUnit.SECONDS),"first actor stalled");
        pool.submit(actor,EventTracer.task(TraceContext.connection(51),"test_second",()->{order.add(2);done.countDown();}));
        pool.submit(other,EventTracer.task(TraceContext.connection(52),"test_other",independent::countDown));
        check(independent.await(2,TimeUnit.SECONDS),"different actor could not run concurrently");release.countDown();
        check(done.await(2,TimeUnit.SECONDS),"actor tasks stalled");pool.shutdown();check(order.equals(java.util.Arrays.asList(1,2)),"actor FIFO changed");

        ConnectionsImpl<Integer> generic=new ConnectionsImpl<>();final List<Integer> values=new ArrayList<>();
        ConnectionHandler<Integer> sink=new ConnectionHandler<Integer>(){public void send(Integer n){values.add(n);}public void close(){}};
        int id=generic.connect(sink);check(generic.subscribe(id,"/generic","17"),"subscribe failed");
        java.util.Map<Integer,String> snapshot=generic.getSubscribers("/generic");
        try{snapshot.clear();throw new AssertionError("snapshot mutable");}catch(UnsupportedOperationException expected){}
        Integer original=Integer.valueOf(1042);generic.send("/generic",original);check(values.get(0)==original,"generic value changed");
        generic.disconnect(id);check(generic.getSubscribers("/generic").isEmpty(),"disconnect membership leaked");check(snapshot.size()==1,"snapshot not detached");

        TraceInputStream input=new TraceInputStream(new ByteArrayInputStream("ab".getBytes(StandardCharsets.UTF_8)),61);
        byte[] bytes=new byte[8];check(input.read(bytes,0,8)==2,"TPC wrapper changed read");input.consumedByte();check(input.atReadEnd(),"TPC read accounting");input.consumedByte();check(input.read(bytes,0,8)==-1,"TPC EOF changed");
        // Give the final wrapper task its normal finally/actor bookkeeping before capture ends.
        Thread.sleep(100);
        EventTracer.stop("test_complete");
        System.out.println("PASS framing, partial writes, actor FIFO/concurrency, generic routing, TPC input, scopes");
    }
}
