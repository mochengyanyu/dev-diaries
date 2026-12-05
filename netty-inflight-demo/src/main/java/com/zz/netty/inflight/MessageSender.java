package com.zz.netty.inflight;

import com.zz.netty.message.RequestBody;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;

public class MessageSender implements Sender{

    private Channel channel;

    public MessageSender(Channel channel){
        this.channel = channel;
    }

    @Override
    public ChannelFuture sender(RequestBody requestBody) {
        ChannelFuture channelFuture = channel.writeAndFlush(requestBody);
        return channelFuture;
    }
}
