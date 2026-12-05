package com.zz.netty.inflight;


import com.zz.netty.message.Response;
import io.netty.util.HashedWheelTimer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * 服务端请求去重：客户端超时重发会携带相同 requestId，
 * 已经处理过的请求直接返回缓存响应，不再重复执行业务方法。
 */
public final class DuplicateFilter {

    private static final Logger log = LoggerFactory.getLogger(DuplicateFilter.class);

    private final HashedWheelTimer timer;
    private final long retainMs;
    private final ConcurrentHashMap<String, Response<?>> cache = new ConcurrentHashMap<>();

    public DuplicateFilter(HashedWheelTimer timer, long retainMs) {
        this.timer = timer;
        this.retainMs = retainMs;
    }

    public Response<?> get(String requestId) {
        return cache.get(requestId);
    }

    public void remember(String requestId, Response<?> response) {
        if (cache.putIfAbsent(requestId, response) != null) {
            return;
        }
        timer.newTimeout(t -> {
            cache.remove(requestId, response);
            log.debug("去重缓存过期, requestId={}", requestId);
        }, retainMs, TimeUnit.MILLISECONDS);
    }

    public int size() {
        return cache.size();
    }
}
