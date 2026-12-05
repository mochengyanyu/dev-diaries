package com.zz.netty.server;

import com.zz.netty.codec.ByteToMessageDecode;
import com.zz.netty.codec.MessageToByteEncode;
import com.zz.netty.inflight.DuplicateFilter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.socket.SocketChannel;

public class RpcServerPipline extends ChannelInitializer<SocketChannel> {

    private final DuplicateFilter duplicateFilter;

    public RpcServerPipline(DuplicateFilter duplicateFilter){
        this.duplicateFilter = duplicateFilter;
    }

    @Override
    protected void initChannel(SocketChannel socketChannel) throws Exception {
        ChannelPipeline pipeline = socketChannel.pipeline();
        pipeline.addLast(new ByteToMessageDecode());
        pipeline.addLast(new MessageToByteEncode());
        pipeline.addLast(new RpcServerHandler(duplicateFilter));
    }
}
