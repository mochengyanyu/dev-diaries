package com.zz.netty.codec;

import com.zz.netty.utils.HessianSerializable;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

public class MessageToByteEncode extends MessageToByteEncoder<Object> {

    @Override
    protected void encode(ChannelHandlerContext channelHandlerContext, Object object, ByteBuf byteBuf) throws Exception {
        byte[] encode = HessianSerializable.encode(object);
        byteBuf.writeInt(encode.length);
        byteBuf.writeBytes(encode);
    }

}
