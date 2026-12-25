package bgu.spl.net.impl.stomp;

import bgu.spl.net.trace.EventTracer;
import bgu.spl.net.trace.TraceContext;

import bgu.spl.net.srv.Server;
import bgu.spl.net.impl.stomp.StompMessagingProtocolImpl;

import bgu.spl.net.impl.stomp.StompEncoderDecoder;

/** Entry point: the transport mode changes scheduling, not STOMP behavior. */
public class StompServer {

    public static void main(String[] args) {


        if (args.length < 2) {
            System.out.println("Error: Missing arguments. Usage: StompServer <port> <tpc/reactor>");
            return;
        }


        int port = Integer.parseInt(args[0]);
        String serverType = args[1];


        if (serverType.equals("tpc") || serverType.equals("reactor")) EventTracer.start(serverType);

        if (serverType.equals("tpc")) {
            Server.threadPerClient(
                    port,
                    StompMessagingProtocolImpl::new,
                    StompEncoderDecoder::new
            ).serve();

        } else if (serverType.equals("reactor")) {
            Server.reactor(
                    Runtime.getRuntime().availableProcessors(),
                    port,
                    StompMessagingProtocolImpl::new,
                    StompEncoderDecoder::new
            ).serve();

        } else {
            System.out.println("Error: Unknown server type: " + serverType);
        }
    }
}