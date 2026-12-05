package com.zz.netty.client;

import com.zz.netty.inflight.HashedWheelTimerHold;
import com.zz.netty.inflight.InflightWindow;
import com.zz.netty.inflight.MessageSender;
import com.zz.netty.inflight.Sender;
import com.zz.netty.message.RequestBody;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelOption;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.concurrent.CompletableFuture;

public class RpcClient implements AutoCloseable{

    private static final Logger logger = LoggerFactory.getLogger(RpcClient.class);

    private static final int MAX_RETRIES = 3;
    private static final long RETRY_INTERVAL_MS = 1000;

    private int port;
    private String host;
    private Bootstrap bootstrap;
    private NioEventLoopGroup group;
    private Channel channel;
    private volatile boolean started;
    private final boolean ownsGroup;
    private final InflightWindow inflightWindow;
    private Sender sender;

    public RpcClient(int port, String host){
        this(port, host, new NioEventLoopGroup(), true);
    }

    /** 共享 EventLoopGroup，适用于大量连接压测；stop 时不会关闭外部传入的 group。 */
    public RpcClient(int port, String host, NioEventLoopGroup group){
        this(port, host, group, false);
    }

    private RpcClient(int port, String host, NioEventLoopGroup group, boolean ownsGroup){
        this.port = port;
        this.host = host;
        this.group = group;
        this.ownsGroup = ownsGroup;
        this.bootstrap = new Bootstrap();
        this.inflightWindow = new InflightWindow(MAX_RETRIES, RETRY_INTERVAL_MS, HashedWheelTimerHold.getTimer());
        this.bootstrap.group(group)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.SO_KEEPALIVE,true)
                .option(ChannelOption.TCP_NODELAY,true)
                .handler(new RpcClientPipline(inflightWindow));
    }

    public RpcClient start(){
        if (started && channel != null && channel.isActive()) {
            return this;
        }
        try {
            startAsync().join();
        } catch (Throwable e) {
            logger.info("客户端连接失败,host={},port = {}", host, port, e);
        }
        return this;
    }

    public CompletableFuture<Void> startAsync(){
        if (started && channel != null && channel.isActive()) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> future = new CompletableFuture<>();
        ChannelFuture channelFuture = bootstrap.connect(new InetSocketAddress(host, port));
        channelFuture.addListener(f -> {
            if (f.isSuccess()) {
                Channel connected = channelFuture.channel();
                synchronized (this) {
                    channel = connected;
                    started = true;
                }
                logger.info("客户端连接成功，host = {},port = {}", host, port);
                connected.closeFuture().addListener(cf -> {
                    synchronized (this) {
                        if (channel == connected) {
                            channel = null;
                            started = false;
                        }
                    }
                    logger.info("客户端关闭");
                    inflightWindow.failCancel(new IllegalStateException("RPC 连接已关闭"));
                });
                future.complete(null);
            } else {
                logger.info("客户端连接失败,host={},port = {}", host, port, f.cause());
                future.completeExceptionally(f.cause());
            }
        });
        return future;
    }

    public boolean isStarted(){
        return started;
    }

    /**
     * 注册到飞行窗口并返回响应 future；未收到响应时由时间轮自动重发。
     */
    public CompletableFuture<Object> send(RequestBody requestBody){
        this.sender = new MessageSender(getChannel());
        return inflightWindow.submit(requestBody, sender);
    }

    public void cancel(String requestId){
        inflightWindow.cancel(requestId);
    }

    public void stop(){
        inflightWindow.failCancel(new IllegalStateException("客户端已关闭"));
        if (ownsGroup) {
            group.shutdownGracefully();
        }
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
