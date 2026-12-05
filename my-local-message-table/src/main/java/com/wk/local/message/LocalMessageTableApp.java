package com.wk.local.message;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 *  自己实现的基于自定义注解的本地消息表实现的分布式事务
 */  
@SpringBootApplication
@MapperScan({"com.wk.local.message.mapper"})
public class LocalMessageTableApp {
    public static void main(String[] args) {
        SpringApplication.run(LocalMessageTableApp.class,args);
    }
}