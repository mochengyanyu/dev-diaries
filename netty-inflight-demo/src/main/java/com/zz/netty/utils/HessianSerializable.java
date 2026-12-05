package com.zz.netty.utils;

import com.caucho.hessian.io.Hessian2Input;
import com.caucho.hessian.io.Hessian2Output;
import com.caucho.hessian.io.SerializerFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;

public class HessianSerializable<T> {

    private static final Logger log = LoggerFactory.getLogger(HessianSerializable.class);

    // SerializerFactory 可复用，有助于提升性能
    private static final SerializerFactory SERIALIZER_FACTORY = new SerializerFactory();

    public  static <T> byte[] encode(T data){
        if (data == null){
            try {
                throw new Exception("序列化的数据不能为空....");
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        Hessian2Output out = new Hessian2Output(bos);
        out.setSerializerFactory(SERIALIZER_FACTORY);
        try {
            out.writeObject(data);
            out.flush();          // 确保数据完全写入底层流
        } catch (IOException e) {
            throw new RuntimeException("Hessian 序列化失败", e);
        } finally {
            try {
                out.close();
            } catch (IOException ignored) {
            }
        }
        return bos.toByteArray();
    }


    public static <T> T decode(byte[] data){
        if (data == null || data.length==0){
            try {
                throw new Exception("反序列的数据不能为空....");
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        ByteArrayInputStream bis = new ByteArrayInputStream(data);
        Hessian2Input in = new Hessian2Input(bis);
        in.setSerializerFactory(SERIALIZER_FACTORY);
        try {
            return (T) in.readObject();
        } catch (IOException e) {
            throw new RuntimeException("Hessian 反序列化失败", e);
        } finally {
            try {
                in.close();
            } catch (IOException ignored) {
                log.error("Hessian 反序列化失败", ignored);
            }
        }
    }

}
