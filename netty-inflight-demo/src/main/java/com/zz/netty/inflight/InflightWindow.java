package com.zz.netty.inflight;

import com.zz.netty.consta.MessageStatus;
import com.zz.netty.message.RequestBody;
import com.zz.netty.message.Response;
import io.netty.channel.ChannelFuture;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


import java.util.*;
import java.util.concurrent.*;

/**
 * 飞行的窗口
 */
public class InflightWindow {
    private final static Logger log = LoggerFactory.getLogger(InflightWindow.class);
    //窗口的大小
    private final int MAX_WINDOW_SIZE = 32;
    private final int MAX_RETRY_COUNT;
    private final long retryIntervalMs;
    private Sender sender;
    private HashedWheelTimer timer;
    private InflightMessage[] window = new InflightMessage[MAX_WINDOW_SIZE];
    private Object lock = new Object();
    private ArrayDeque<InflightMessage> waiteQueue = new ArrayDeque<>(1000);
    //用来存放飞行消息与对应的消息id的
    private final Map<String,InflightMessage> inflightMessageMap = new ConcurrentHashMap<>();

    public InflightWindow(int maxRetries, long retryIntervalMs, HashedWheelTimer timer) {
        if (maxRetries < 0 || retryIntervalMs <= 0) {
            throw new IllegalArgumentException("飞行窗口参数不合法");
        }
        this.MAX_RETRY_COUNT = maxRetries;
        this.retryIntervalMs = retryIntervalMs;
        this.timer = timer;
    }


    public CompletableFuture<Object> submit(RequestBody requestBody,Sender sender){
        this.sender = sender;
        InflightMessage message = new InflightMessage(requestBody);
        String requestId = requestBody.getRequestId();
        inflightMessageMap.put(requestId,message);
        //有短暂的并发窗口
        synchronized (lock){
            if (message == inflightMessageMap.get(requestId) && message.isActive()){
                //先去找位置
                int slot = findSlot();
                if (slot >= 0){
                    //说明窗口中有位置了
                    window[slot] = message;
                    message.setSlot(slot);
                }else {
                    //说明窗口中没有位置了
                    waiteQueue.add(message);
                    message.setInQueue(true);
                }
            }
        }
        // 发送消息，这里进行直接发送
        startSendInflightMessage(message);
        return message.getResult();
    }

    /**
     * 开始发送
     * @param message
     */
    private void startSendInflightMessage(InflightMessage message){
        if (!(message.isActive())){
            log.info("当前消息已经不活跃了,requestId={}",message);
            return;
        }
        scheduleRegieter(message);
        sendMessage(message);
    }

    /**
     * 发送消息
     * @param message
     */
    private void sendMessage(InflightMessage message){
        //还在等待队列中排队的消息不允许发送,等窗口补位时(finish -> startSendInflightMessage)才会真正发送
        if (message.isInQueue()){
            return;
        }
        ChannelFuture channelFuture = this.sender.sender(message.getRequestBody());
        channelFuture.addListener((future) -> {
            if (future.isSuccess()){
                //发送成功后修改它的状态
                message.cast(MessageStatus.MESSAGE_NO_ACK.getCode(),MessageStatus.MESSAGE_IN_FLIGHRING.getCode());
            } else {
                //发送失败后进行重试,只重试一次,这里是人为的重试次数
                Throwable cause = future.cause();
                if (cause == null) {
                    // future 被取消等场景下 cause 可能为空，兜底
                    cause = new Exception("消息发送失败");
                }
                log.warn("消息发送失败, requestId={}", message.getRequestId(), cause);
                //这里就不进行重试了
                complete(message,null,cause);
            }
        });
    }

    /**
     * 定时任务
     */
    private void scheduleRegieter(InflightMessage message){
        Timeout timeout = timer.newTimeout(t -> onTimer(message), retryIntervalMs, TimeUnit.MILLISECONDS);
        message.setTimeout(timeout);
    }

    public void onTimer(InflightMessage message){
        //如果消息已经不活跃了，则不进行重试
        String requestId = message.getRequestId();
        if (!(message.isActive()) || message.isInQueue() || inflightMessageMap.get(requestId) != message){
            return;
        }
        //这里也不需要去重试,则去做清理工作
        if (message.getRetryCount().get() >= MAX_RETRY_COUNT) {
            //清理工作
            finish(message,null,new TimeoutException("消息重试次数超过最大次数"));
            return;
        }
        //自增一个
        message.increment();
        log.info("飞行窗口重发消息, requestId={}===>第{}次重发", requestId, message.getRetryCount());
        //然后再进行消息的重发
        sendMessage(message);
        //这里进行重试,首先是进行任务定时器的重新注册
        scheduleRegieter(message);
    }

    /**
     * 做一些清理工作,最后的清理过程都在这
     * @param message
     * @param result
     * @param cause
     */
    public void finish(InflightMessage message,Object result,Throwable cause){
        String requestId = message.getRequestId();
        //直接移除
        inflightMessageMap.remove(requestId, message);
        //这里是取消定时任务
        message.deactivate();
        InflightMessage nextMessage = null;
        synchronized (lock) {
            if (message.isInQueue()){
                waiteQueue.remove(message);
                message.setInQueue(false);
            }
            int slot = message.getSlot();
            if (slot >= 0 && slot < MAX_WINDOW_SIZE && window[slot] == message){
                window[slot] = null;
                message.setSlot(-1);
            }
            InflightMessage first = waiteQueue.pollFirst();
            if (first != null) {
                nextMessage = first;
                nextMessage.setSlot(slot);
                window[slot] = nextMessage;
                nextMessage.setInQueue(false);
            }
        }
        //这里还要讲接口封装
        complete(message,result,cause);
        //这里进行一个发送
        if (nextMessage != null) {
            startSendInflightMessage(nextMessage);
        }
    }

    public int queueSize(){
        return waiteQueue.size();
    }

    /**
     * 确认机制
     * @param response
     * @param result
     * @param cause
     */
    public void acknowledge(Response response,Object result, Throwable cause){
        String requestId = response.getRequestId();
        InflightMessage message = inflightMessageMap.get(requestId);
        if (message != null) {
            finish(message, result, cause);
        }
    }

    /** 调用方主动放弃（例如调用方自己的等待超时）。 */
    public void cancel(String requestId) {
        InflightMessage message = inflightMessageMap.get(requestId);
        if (message != null) {
            finish(message, null, new CancellationException("RPC 调用已取消: " + requestId));
        }
    }

    /** 也有可能是全部掉线了 */
    public void failCancel(Throwable cause) {
        List<InflightMessage> failed = new ArrayList<>();
        synchronized (lock) {
            for (InflightMessage message : new ArrayList<>(inflightMessageMap.values())) {
                String requestId = message.getRequestId();
                if (inflightMessageMap.remove(requestId, message) && message.deactivate()) {
                    failed.add(message);
                    message.setSlot(-1);
                    message.setInQueue(false);
                }
            }
            Arrays.fill(window, null);
            waiteQueue.clear();
        }
        // future 的回调可能重入窗口，放到锁外完成
        for (InflightMessage message : failed) {
            complete(message, null, cause);
        }
    }

    public void complete(InflightMessage message,Object result,Throwable cause){
        if (cause == null){
            message.getResult().complete(result);
        } else {
          message.getResult().completeExceptionally(cause);
        }
    }

    private int findSlot(){
        for (int i = 0 ; i<MAX_WINDOW_SIZE; i++) {
            if (window[i] == null){
                return i;
            }
        }
        return -1;
    }


}
