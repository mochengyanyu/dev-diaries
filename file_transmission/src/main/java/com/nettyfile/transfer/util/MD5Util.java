package com.nettyfile.transfer.util;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * 用于文件块完整性验证的MD5校验工具。
 */
public final class MD5Util {

    private static final char[] HEX_CHARS = "0123456789abcdef".toCharArray();

    private MD5Util() {

    }

    /**
     * 计算给定数据的MD5哈希值。
     * @param data input bytes
     * @return 16-byte MD5 digest
     */
    public static byte[] compute(byte[] data) {
        if (data == null || data.length == 0) {
            return new byte[16];
        }
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            return md.digest(data);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("MD5 algorithm not available", e);
        }
    }

    /**
     * 计算MD5摘要并以十六进制字符串的形式返回。
     */
    public static String computeHex(byte[] data) {
        return bytesToHex(compute(data));
    }

    /**
     * 在常数时间内比较两个摘要是否相等。
     */
    public static boolean equals(byte[] a, byte[] b) {
        if (a == null || b == null) {
            return a == b;
        }
        if (a.length != b.length) {
            return false;
        }
        // Constant-time comparison
        int result = 0;
        for (int i = 0; i < a.length; i++) {
            result |= a[i] ^ b[i];
        }
        return result == 0;
    }

    /**
     * 将字节转换为小写十六进制字符串。
     */
    public static String bytesToHex(byte[] bytes) {
        char[] hex = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            int v = bytes[i] & 0xFF;
            hex[i * 2] = HEX_CHARS[v >>> 4];
            hex[i * 2 + 1] = HEX_CHARS[v & 0x0F];
        }
        return new String(hex);
    }
}
