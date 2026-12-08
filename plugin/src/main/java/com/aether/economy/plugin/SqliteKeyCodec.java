package com.aether.economy.plugin;

import com.aether.database.UuidFastCodec;
import org.jetbrains.annotations.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.math.BigInteger;
import java.nio.ByteOrder;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.UUID;

/**
 * SQLite Schema v2 纯二进制编解码工具（直接复用 {@code aether-database} 的 {@link UuidFastCodec}）。
 *
 * <ul>
 *   <li>UUID 统一存为 <b>16 字节大端序 BLOB</b>（与小写标准 UUID 字符串的 {@code ORDER BY owner_key ASC} 字典序一致）。</li>
 *   <li>非 UUID 的系统短账户名（如 {@code "vault"}、{@code "admin"}）按 TEXT 原样存取。</li>
 *   <li>{@code post_balances} 统一压成定长 {@code 8 * n} 字节大端序 BLOB。</li>
 * </ul>
 */
final class SqliteKeyCodec {

    static final int SCHEMA_VERSION = 2;

    private static final VarHandle LONG_BE =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

    private SqliteKeyCodec() {}

    /** 尝试把标准 36 位小写 UUID 字符串解析为 16 字节大端数组；非 UUID 系统名返回 null。 */
    static byte @Nullable [] tryParseCanonicalUuidBytes(String text) {
        if (text == null || text.length() != 36) return null;
        if (text.charAt(8) != '-' || text.charAt(13) != '-' || text.charAt(18) != '-' || text.charAt(23) != '-') {
            return null;
        }
        byte[] out = new byte[16];
        int byteIdx = 0;
        for (int i = 0; i < 36; ) {
            if (i == 8 || i == 13 || i == 18 || i == 23) {
                i++;
                continue;
            }
            int hi = lowerHex(text.charAt(i++));
            int lo = lowerHex(text.charAt(i++));
            if ((hi | lo) < 0) return null;
            out[byteIdx++] = (byte) ((hi << 4) | lo);
        }
        return out;
    }

    static void bindUuid(PreparedStatement ps, int index, UUID uuid) throws SQLException {
        ps.setBytes(index, UuidFastCodec.toBytes(uuid));
    }

    static void bindNullableUuid(PreparedStatement ps, int index, @Nullable UUID uuid) throws SQLException {
        if (uuid == null) {
            ps.setNull(index, Types.BLOB);
        } else {
            ps.setBytes(index, UuidFastCodec.toBytes(uuid));
        }
    }

    static void bindOwnerKey(PreparedStatement ps, int index, String ownerKey) throws SQLException {
        byte[] bytes = tryParseCanonicalUuidBytes(ownerKey);
        if (bytes != null) {
            ps.setBytes(index, bytes);
        } else {
            ps.setString(index, ownerKey);
        }
    }

    static @Nullable UUID readUuid(ResultSet rs, int index) throws SQLException {
        byte[] bytes = rs.getBytes(index);
        return bytes == null || bytes.length != 16 ? null : UuidFastCodec.fromBytes(bytes);
    }

    static String readOwnerKey(ResultSet rs, int index) throws SQLException {
        Object raw = rs.getObject(index);
        if (raw instanceof byte[] bytes && bytes.length == 16) {
            return UuidFastCodec.fromBytes(bytes).toString();
        }
        return raw == null ? "" : raw.toString();
    }

    static void bindLongArray(PreparedStatement ps, int index, long[] values) throws SQLException {
        if (values == null || values.length == 0) {
            ps.setBytes(index, new byte[0]);
            return;
        }
        byte[] buf = new byte[values.length * Long.BYTES];
        for (int i = 0; i < values.length; i++) {
            LONG_BE.set(buf, i * Long.BYTES, values[i]);
        }
        ps.setBytes(index, buf);
    }

    static long[] readLongArray(ResultSet rs, int index) throws SQLException {
        byte[] bytes = rs.getBytes(index);
        if (bytes == null || bytes.length == 0) return new long[0];
        int count = bytes.length / Long.BYTES;
        long[] out = new long[count];
        for (int i = 0; i < count; i++) {
            out[i] = (long) LONG_BE.get(bytes, i * Long.BYTES);
        }
        return out;
    }

    /**
     * 把 SQLite 三段位拆分 SUM 结果拼回精确 {@link BigInteger}，防止超过 {@link Long#MAX_VALUE} 时触发
     * SQLite 64 位 {@code integer overflow}，且每种币仅返回 1 行。
     */
    static BigInteger exactSumFromLimbs(long low24Sum, long mid20Sum, long high20Sum) {
        return BigInteger.valueOf(low24Sum)
                .add(BigInteger.valueOf(mid20Sum).shiftLeft(24))
                .add(BigInteger.valueOf(high20Sum).shiftLeft(44));
    }

    private static int lowerHex(char c) {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        return -1;
    }
}
