package com.aether.economy.plugin;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.math.BigInteger;
import java.nio.ByteOrder;

/**
 * 不会溢出的多线程货币总供应量（M2）计数器。
 *
 * <p>通俗原理：
 * <ul>
 *   <li><b>为什么不用 {@code AtomicLong}？</b> 全服多个满额玩家相加很容易超过 {@link Long#MAX_VALUE}（922 京）导致溢出变负数。</li>
 *   <li><b>为什么不每次 {@code new BigInteger}？</b> 高频转账会产生大量临时对象给 GC 施压，且单把锁容易在多线程下堵车。</li>
 *   <li><b>这里怎么做？</b> 把 1 把算盘拆成 <b>16 把小算盘（{@link Stripe}）</b>，每把用 3 个 {@code long}
 *       （{@code lo / hi / top} = 192 位有符号整数，像竖式加法一样满 2^64 自动进位/借位），写入零堆分配；
 *       线程按自身 ID 拨对应的那把小算盘，减少锁竞争。</li>
 *   <li>读取总量时按 {@code 0 -> 15} 固定顺序依次锁住所有分段求和，既不会读到“半截错数”，也不会死锁
 *       （且内部绝不反向获取账户锁）。</li>
 * </ul>
 */
final class ExactSupplyCounter {

    private static final int STRIPES = 16;
    private static final int STRIPE_MASK = STRIPES - 1;
    private static final BigInteger MAX_LONG = BigInteger.valueOf(Long.MAX_VALUE);
    private static final BigInteger MIN_LONG = BigInteger.valueOf(Long.MIN_VALUE);
    private static final VarHandle LONG_BE =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

    private final Stripe[] stripes = new Stripe[STRIPES];
    /** 开服时从数据库载入的精确基数，加上 16 个分段的运行期增量即为当前全服总量。 */
    private BigInteger base = BigInteger.ZERO;

    /** 单把 192 位（24 字节二补码）小算盘：低 64 位 lo + 中 64 位 hi + 高 64 位 top。 */
    private static final class Stripe {
        long lo;
        long hi;
        long top;

        /** 192 位带进位/借位的竖式加减法（delta 可正可负，支持整个 long 范围）。 */
        void add(long delta) {
            long oldLo = lo;
            long newLo = oldLo + delta;
            lo = newLo;
            long carry;
            if (delta > 0L) {
                // 正数相加后按无符号看反而变小了，说明低 64 位溢出，向 hi 进 +1
                carry = Long.compareUnsigned(newLo, oldLo) < 0 ? 1L : 0L;
            } else {
                // 负数相加（减法）后按无符号看反而变大了，说明低 64 位不够减，向 hi 借 -1
                carry = Long.compareUnsigned(newLo, oldLo) > 0 ? -1L : 0L;
            }
            if (carry != 0L) {
                long oldHi = hi;
                long newHi = oldHi + carry;
                hi = newHi;
                if (carry > 0L && newHi == 0L) {
                    top++; // hi 从 0xFFFF..FFFF 进位归零 -> top + 1
                } else if (carry < 0L && oldHi == 0L) {
                    top--; // hi 从 0 借位成 0xFFFF..FFFF -> top - 1
                }
            }
        }

        BigInteger toBigInteger() {
            // 快路径：没超出普通 64 位 long 范围时，直接返回，不分配 byte[24]
            if (top == 0L && hi == 0L && lo >= 0L) {
                return BigInteger.valueOf(lo);
            }
            if (top == -1L && hi == -1L && lo < 0L) {
                return BigInteger.valueOf(lo);
            }
            byte[] be = new byte[24];
            LONG_BE.set(be, 0, top);
            LONG_BE.set(be, 8, hi);
            LONG_BE.set(be, 16, lo);
            return new BigInteger(be);
        }

        void reset() {
            lo = 0L;
            hi = 0L;
            top = 0L;
        }
    }

    ExactSupplyCounter() {
        for (int i = 0; i < STRIPES; i++) {
            stripes[i] = new Stripe();
        }
    }

    /** 热路径写入：按线程 ID 路由到 16 个分段之一，零对象分配。 */
    void add(long delta) {
        if (delta == 0L) return;
        Stripe stripe = stripes[(int) (Thread.currentThread().threadId() & STRIPE_MASK)];
        synchronized (stripe) {
            stripe.add(delta);
        }
    }

    /** 启动初始化时重置全部 16 个分段并写入精确基数。 */
    void setExact(BigInteger value) {
        setRecursive(0, value == null ? BigInteger.ZERO : value);
    }

    /** 获取当前精确总供应量（O(1)，仅锁 16 个轻量分段，不扫数据库）。 */
    BigInteger toBigInteger() {
        return sumRecursive(0, BigInteger.ZERO);
    }

    /** 返回饱和钳位到 long 范围的总供应量（供 MacroSnapshot 使用，超上限返回 Long.MAX_VALUE 而非回绕成负数）。 */
    long toClampedLong() {
        BigInteger total = toBigInteger();
        if (total.compareTo(MAX_LONG) >= 0) return Long.MAX_VALUE;
        if (total.compareTo(MIN_LONG) <= 0) return Long.MIN_VALUE;
        return total.longValue();
    }

    /** 按 0 -> 15 顺序逐层加锁清零并更新 base，避免并发撕裂与死锁。 */
    private void setRecursive(int idx, BigInteger value) {
        if (idx == STRIPES) {
            this.base = value;
            return;
        }
        synchronized (stripes[idx]) {
            stripes[idx].reset();
            setRecursive(idx + 1, value);
        }
    }

    /** 按 0 -> 15 顺序逐层加锁累加全部 16 个分段与 base，保证读取到一致快照。 */
    private BigInteger sumRecursive(int idx, BigInteger acc) {
        if (idx == STRIPES) {
            return acc.add(this.base);
        }
        synchronized (stripes[idx]) {
            return sumRecursive(idx + 1, acc.add(stripes[idx].toBigInteger()));
        }
    }
}
