package com.zz.netty.inflight;

import com.zz.netty.message.RequestBody;
import io.netty.channel.ChannelFuture;

@FunctionalInterface
public interface Sender {

    //消息的发送
    public ChannelFuture sender(RequestBody requestBody);

}
