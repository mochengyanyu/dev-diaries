package com.zz.netty.bench;

import com.zz.netty.client.RpcClient;
import com.zz.netty.message.RequestBody;
import com.zz.netty.message.Response;
import com.zz.netty.server.RpcServer;
import io.netty.channel.nio.NioEventLoopGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public final class ReliabilityBenchmark {

    private static final Logger log = LoggerFactory.getLogger(ReliabilityBenchmark.class);

    private ReliabilityBenchmark() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            printUsage();
            return;
        }
        switch (args[0].toLowerCase(Locale.ROOT)) {
            case "server" -> runServer(args);
            case "bench" -> runBench(args);
            default -> printUsage();
        }
    }

    private static void printUsage() {
        log.info("用法：");
        log.info("  启动服务端: java -jar netty-inflight-demo-1.0-SNAPSHOT.jar server [port] [workerThreads] [backlog] [host]");
        log.info("  启动压测端: java -jar netty-inflight-demo-1.0-SNAPSHOT.jar bench [host] [port] [connections] [messagesPerConnection] [eventLoopThreads] [connectTimeoutMs] [requestTimeoutMs] [connectConcurrency] [sendConcurrency]");
        log.info("示例：");
        log.info("  java -jar netty-inflight-demo-1.0-SNAPSHOT.jar server 9313 16 8192 0.0.0.0");
        log.info("  java -jar netty-inflight-demo-1.0-SNAPSHOT.jar bench 192.168.10.104 9313 10000 10 16 10000 15000 200 200");
    }

    private static void runServer(String[] args) throws Exception {
        int port = intArg(args, 1, 9313);
        int workerThreads = intArg(args, 2, Math.max(4, Runtime.getRuntime().availableProcessors() * 2));
        int backlog = intArg(args, 3, 8192);
        String host = args.length > 4 ? args[4] : "0.0.0.0";

        RpcServer server = new RpcServer(port, host, workerThreads, backlog).start();
        log.info("服务端已启动, host={}, port={}, workerThreads={}, backlog={}",
                host, port, workerThreads, backlog);
        new CountDownLatch(1).await();
    }

    private static void runBench(String[] args) throws Exception {
        String host = args.length > 1 ? args[1] : "127.0.0.1";
        int port = intArg(args, 2, 9313);
        int connections = intArg(args, 3, 10000);
        int messagesPerConnection = intArg(args, 4, 10);
        int eventLoopThreads = intArg(args, 5, Math.max(4, Runtime.getRuntime().availableProcessors() * 2));
        int connectTimeoutMs = intArg(args, 6, 10000);
        int requestTimeoutMs = intArg(args, 7, 15000);
        int connectConcurrency = intArg(args, 8, 200);
        int sendConcurrency = intArg(args, 9, 200);

        if (connections <= 0 || messagesPerConnection <= 0 || eventLoopThreads <= 0
                || connectTimeoutMs <= 0 || requestTimeoutMs <= 0
                || connectConcurrency <= 0 || sendConcurrency <= 0) {
            throw new IllegalArgumentException("压测参数必须大于 0");
        }

        log.info("开始压测, host={}, port={}, connections={}, messagesPerConnection={}, eventLoopThreads={}, connectConcurrency={}, sendConcurrency={}",
                host, port, connections, messagesPerConnection, eventLoopThreads, connectConcurrency, sendConcurrency);

        NioEventLoopGroup group = new NioEventLoopGroup(eventLoopThreads);
        List<RpcClient> allClients = Collections.synchronizedList(new ArrayList<>(connections));
        List<ClientEntry> connectedClients = Collections.synchronizedList(new ArrayList<>(connections));
        List<String> errors = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger connected = new AtomicInteger();
        AtomicInteger connectFailed = new AtomicInteger();

        ExecutorService connectPool = Executors.newFixedThreadPool(connectConcurrency);
        CountDownLatch connectLatch = new CountDownLatch(connections);
        long connectStart = System.currentTimeMillis();

        for (int i = 0; i < connections; i++) {
            final int index = i;
            connectPool.execute(() -> {
                RpcClient client = new RpcClient(port, host, group);
                allClients.add(client);
                try {
                    client.startAsync().get(connectTimeoutMs, TimeUnit.MILLISECONDS);
                    connected.incrementAndGet();
                    connectedClients.add(new ClientEntry(index, client));
                } catch (Exception e) {
                    connectFailed.incrementAndGet();
                    addError(errors, "连接失败 index=" + index + ", error=" + rootMessage(e));
                } finally {
                    connectLatch.countDown();
                }
            });
        }

        connectLatch.await();
        connectPool.shutdown();
        long connectCost = System.currentTimeMillis() - connectStart;
        log.info("建链完成, 成功={}, 失败={}, 耗时={}ms", connected.get(), connectFailed.get(), connectCost);

        if (connected.get() == 0) {
            log.error("没有连接成功，终止压测");
            cleanup(allClients, group);
            return;
        }

        Stats stats = new Stats();
        ExecutorService sendPool = Executors.newFixedThreadPool(sendConcurrency);
        CountDownLatch sendLatch = new CountDownLatch(connectedClients.size());
        long sendStart = System.currentTimeMillis();

        for (ClientEntry entry : connectedClients) {
            sendPool.execute(() -> {
                try {
                    for (int j = 0; j < messagesPerConnection; j++) {
                        if (Thread.currentThread().isInterrupted()) {
                            break;
                        }
                        String requestId = entry.index() + "-" + j;
                        String payload = "payload-" + requestId;
                        stats.attempted.incrementAndGet();
                        try {
                            Response<?> response = (Response<?>) entry.client()
                                    .send(new RequestBody(requestId, payload))
                                    .get(requestTimeoutMs, TimeUnit.MILLISECONDS);
                            if (response != null
                                    && response.getCode() == 200
                                    && requestId.equals(response.getRequestId())
                                    && payload.equals(String.valueOf(response.getResult()))) {
                                stats.success.incrementAndGet();
                            } else {
                                stats.failure.incrementAndGet();
                                addError(errors, "响应不匹配 requestId=" + requestId + ", response=" + response);
                            }
                        } catch (TimeoutException e) {
                            stats.timeout.incrementAndGet();
                            entry.client().cancel(requestId);
                            addError(errors, "请求超时 requestId=" + requestId);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            stats.failure.incrementAndGet();
                            addError(errors, "发送线程被中断 requestId=" + requestId);
                        } catch (Exception e) {
                            stats.failure.incrementAndGet();
                            addError(errors, "请求失败 requestId=" + requestId + ", error=" + rootMessage(e));
                        }
                    }
                } finally {
                    sendLatch.countDown();
                }
            });
        }

        sendLatch.await();
        sendPool.shutdown();
        long sendCost = System.currentTimeMillis() - sendStart;

        long expectedMessages = (long) connections * messagesPerConnection;
        long skipped = expectedMessages - stats.attempted.get();
        double sentReliability = stats.attempted.get() == 0
                ? 0D
                : stats.success.get() * 100D / stats.attempted.get();
        double endToEndReliability = expectedMessages == 0
                ? 0D
                : stats.success.get() * 100D / expectedMessages;

        log.info("========== 压测结果 ==========");
        log.info("连接: 期望={}, 成功={}, 失败={}", connections, connected.get(), connectFailed.get());
        log.info("消息: 期望={}, 已发送={}, 成功={}, 业务失败={}, 超时={}, 未发送={}",
                expectedMessages, stats.attempted.get(), stats.success.get(), stats.failure.get(), stats.timeout.get(), skipped);
        log.info("耗时: 建链={}ms, 发送={}ms", connectCost, sendCost);
        log.info("已发送消息可靠率={}%, 端到端可靠率={}%",
                String.format("%.4f", sentReliability), String.format("%.4f", endToEndReliability));

        if (!errors.isEmpty()) {
            log.warn("异常样例，最多展示 20 条：");
            for (String error : errors) {
                log.warn(error);
            }
        }

        cleanup(allClients, group);
    }

    private static void cleanup(List<RpcClient> clients, NioEventLoopGroup group) {
        for (RpcClient client : clients) {
            try {
                client.stop();
            } catch (Throwable ignored) {
            }
        }
        group.shutdownGracefully(100, 1000, TimeUnit.MILLISECONDS);
    }

    private static void addError(List<String> errors, String message) {
        synchronized (errors) {
            if (errors.size() < 20) {
                errors.add(message);
            }
        }
    }

    private static String rootMessage(Throwable throwable) {
        Throwable current = throwable;
        while (current.getCause() != null) {
            current = current.getCause();
        }
        return current.getClass().getSimpleName() + ": " + current.getMessage();
    }

    private static int intArg(String[] args, int index, int defaultValue) {
        if (args.length <= index || args[index].trim().isEmpty()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(args[index]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("参数不是合法整数: " + args[index], e);
        }
    }

    private record ClientEntry(int index, RpcClient client) {
    }

    private static final class Stats {
        private final AtomicInteger attempted = new AtomicInteger();
        private final AtomicInteger success = new AtomicInteger();
        private final AtomicInteger failure = new AtomicInteger();
        private final AtomicInteger timeout = new AtomicInteger();
    }
}
