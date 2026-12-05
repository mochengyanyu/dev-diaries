package com.zz.netty.consta;

public enum MessageStatus {
    //未确认消息
    MESSAGE_NO_ACK(100,"未确认消息"),
    //在途消息
    MESSAGE_IN_FLIGHRING(200,"在途消息"),
    //消息已确认
    MESSAGE_ACK(300,"已确认消息");

    private int code;
    private String desc;

    MessageStatus(int code, String desc) {
        this.code = code;
        this.desc = desc;
    }

    public int getCode() {
        return code;
    }

    public void setCode(int code) {
        this.code = code;
    }

    public String getDesc() {
        return desc;
    }

    public void setDesc(String desc) {
        this.desc = desc;
    }
}
