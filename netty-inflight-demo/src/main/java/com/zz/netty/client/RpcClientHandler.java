package com.zz.netty.client;


import com.zz.netty.inflight.InflightWindow;
import com.zz.netty.message.Response;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class RpcClientHandler extends ChannelInboundHandlerAdapter {

    private static final Logger log = LoggerFactory.getLogger(RpcClientHandler.class);

    private final InflightWindow inflightWindow;

    public RpcClientHandler(InflightWindow inflightWindow){
        this.inflightWindow = inflightWindow;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if(msg instanceof Response){
            Response response = (Response)msg;
            // 收到响应，完成请求，后续操作可以把它丢到一个线程池中执行
            inflightWindow.acknowledge(response, response, null);
        } else {
            log.error("获取到数据错误,msg{}",msg);
        }
    }
}
