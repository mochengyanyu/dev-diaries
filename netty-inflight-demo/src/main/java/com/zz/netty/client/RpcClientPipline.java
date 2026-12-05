package com.zz.netty.client;

import com.zz.netty.codec.ByteToMessageDecode;
import com.zz.netty.codec.MessageToByteEncode;
import com.zz.netty.inflight.InflightWindow;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.socket.SocketChannel;

public class RpcClientPipline extends ChannelInitializer<SocketChannel> {

    private final InflightWindow inflightWindow;

    public RpcClientPipline(InflightWindow inflightWindow){
        this.inflightWindow = inflightWindow;
    }

    @Override
    protected void initChannel(SocketChannel socketChannel) throws Exception {
        ChannelPipeline pipeline = socketChannel.pipeline();
        pipeline.addLast(new ByteToMessageDecode());
        pipeline.addLast(new MessageToByteEncode());
        pipeline.addLast(new RpcClientHandler(inflightWindow));
    }
}
