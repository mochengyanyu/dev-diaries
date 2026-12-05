package com.zz.netty.inflight;

import io.netty.util.HashedWheelTimer;

import java.util.concurrent.TimeUnit;

//获取全局的时间轮，是共享的
public class HashedWheelTimerHold {

    private  static final HashedWheelTimer TIMER = new HashedWheelTimer(
            r -> {
                Thread thread = new Thread(r, "rpc-hashed-wheel-timer");
                thread.setDaemon(true);
                return thread;
            },
            100, TimeUnit.MILLISECONDS,
            512);

    private HashedWheelTimerHold(){

    }
    //使用一个单利获取时间轮，共享的
    public static HashedWheelTimer getTimer(){
        return TIMER;
    }

}
