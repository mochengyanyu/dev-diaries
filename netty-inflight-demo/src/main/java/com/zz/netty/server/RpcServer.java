package com.zz.netty.server;

import com.zz.netty.inflight.DuplicateFilter;
import com.zz.netty.inflight.HashedWheelTimerHold;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelOption;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

public class RpcServer implements AutoCloseable{

    private static final Logger logger = LoggerFactory.getLogger(RpcServer.class);

    private int port;
    private String host;
    private ServerBootstrap bootstrap;
    private NioEventLoopGroup bossGroup;
    private NioEventLoopGroup workerGroup;
    private Channel channel;
    private final DuplicateFilter duplicateFilter;

    public RpcServer(int port,String host){
        this(port, host, Math.max(4, Runtime.getRuntime().availableProcessors() * 2), 8192);
    }

    public RpcServer(int port,String host,int workerThreads,int backlog){
        if (workerThreads <= 0 || backlog <= 0) {
            throw new IllegalArgumentException("服务端参数不合法");
        }
        this.port = port;
        this.host = host;
        this.bootstrap = new ServerBootstrap();
        this.bossGroup = new NioEventLoopGroup(1);
        this.workerGroup = new NioEventLoopGroup(workerThreads);
        // 响应缓存保留 60 秒，足以覆盖客户端重发窗口
        this.duplicateFilter = new DuplicateFilter(HashedWheelTimerHold.getTimer(), TimeUnit.SECONDS.toMillis(60));
        this.bootstrap.group(bossGroup,workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, backlog)
                .childOption(ChannelOption.SO_KEEPALIVE,true)
                .childOption(ChannelOption.TCP_NODELAY,true)
                .childHandler(new RpcServerPipline(duplicateFilter));
    }

    public RpcServer start(){
        ChannelFuture channelFuture = bootstrap.bind(new InetSocketAddress(host, port)).awaitUninterruptibly();
        if (channelFuture.isSuccess()){
            logger.info("服务启动成功，host = {},port = {}",host,port);
            channel = channelFuture.channel();
            //注册一个关闭的监听器
            channel.closeFuture().addListener(f->{
                logger.info("服务关闭");
                //只是关闭当前的连接
            });
        }else {
            logger.info("服务启动失败,host={},port = {}",host,port);
        }
        return this;
    }

    public void stop(){
        bossGroup.shutdownGracefully();
        workerGroup.shutdownGracefully();
    }

    public Channel getChannel(){
        if (channel!=null && channel.isActive()){
            return channel;
        }
        return null;
    }

    @Override
    public void close() throws Exception {
        stop();
    }

}
