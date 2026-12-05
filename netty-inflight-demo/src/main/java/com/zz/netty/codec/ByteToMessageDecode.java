package com.zz.netty.codec;

import com.zz.netty.utils.HessianSerializable;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class ByteToMessageDecode extends ByteToMessageDecoder {
    private static final Logger log = LoggerFactory.getLogger(ByteToMessageDecode.class);
    @Override
    protected void decode(ChannelHandlerContext channelHandlerContext, ByteBuf byteBuf, List<Object> list) throws Exception {
        int i = byteBuf.readableBytes();
        if (i < 4){
            log.debug("解码数据长度不够");
            return;
        }
        byteBuf.markReaderIndex();
        int length = byteBuf.readInt();
        if (byteBuf.readableBytes() < length) {
            log.debug("解码数据长度不够");
            byteBuf.resetReaderIndex();
            return;
        }
        byte[] bytes = new byte[length];
        byteBuf.readBytes(bytes);
        Object decode = HessianSerializable.decode(bytes);
        list.add(decode);
    }
}
