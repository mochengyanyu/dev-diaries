package com.zz.netty.inflight;

import com.zz.netty.consta.MessageStatus;
import com.zz.netty.message.RequestBody;
import io.netty.util.Timeout;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 飞行窗口消息,只做消息的流转
 */
public class InflightMessage {
    //消息
    private RequestBody requestBody;
    //结果的封装
    private CompletableFuture<Object> result = new CompletableFuture<Object>();
    //时间定时器
    private Timeout timeout;
    //重试的次数
    private AtomicInteger retryCount = new AtomicInteger(0);
    //是否在队列中
    private volatile boolean inQueue;
    //消息状态
    private volatile AtomicInteger messageStatus = new AtomicInteger(MessageStatus.MESSAGE_NO_ACK.getCode());
    //当前的飞行消息是否活跃的
    private volatile boolean active;
    //当前的消息在队列中的位置(-1的话表示不在窗口中)
    private volatile int slot;

    public InflightMessage(RequestBody requestBody) {
        this.requestBody = requestBody;
        //初始化是否能进行
        this.active = true;
        this.inQueue = false;
        this.slot = -1;
    }

    /**
     * 获取到消息的Id
     * @return
     */
    public String getRequestId() {
        return requestBody.getRequestId();
    }

    //消息状态的变更
    public boolean cast(int expect,int target){
        return messageStatus.compareAndSet(expect,target);
    }

    /** 置为不活跃并取消定时任务，返回本次是否成功置为不活跃。*/
    public boolean deactivate() {
        if (!active) {
            return false;
        }
        active = false;
        Timeout current = timeout;
        if (current != null) {
            current.cancel();
        }
        return true;
    }

    //这里进行自增
    public int increment(){
        retryCount.incrementAndGet();
        return retryCount.get();
    }

    public RequestBody getRequestBody() {
        return requestBody;
    }

    public CompletableFuture<Object> getResult() {
        return result;
    }


    public Timeout getTimeout() {
        return timeout;
    }

    public void setTimeout(Timeout timeout) {
        this.timeout = timeout;
    }

    public AtomicInteger getRetryCount() {
        return retryCount;
    }

    public boolean isInQueue() {
        return inQueue;
    }

    public void setInQueue(boolean inQueue) {
        this.inQueue = inQueue;
    }

    public AtomicInteger getMessageStatus() {
        return messageStatus;
    }

    public boolean isActive() {
        return active;
    }

    public void setActive(boolean active) {
        this.active = active;
    }

    public int getSlot() {
        return slot;
    }

    public void setSlot(int slot) {
        this.slot = slot;
    }

}
