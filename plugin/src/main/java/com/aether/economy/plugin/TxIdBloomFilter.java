package com.aether.economy.plugin;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.atomic.LongAdder;

/**
 * 防重复转账（幂等校验）的“快速安检门”——无锁、可自动扩容的布隆过滤器（硬上限 32 MiB）。
 *
 * <p>通俗原理：
 * <ul>
 *   <li>内部是一块巨大的 0/1 开关数组（每个 {@code long} 存 64 个开关）。</li>
 *   <li>每笔非合并交易提交前，把 {@code txId} 哈希成 6 个下标，把对应开关原子拨成 {@code 1}。</li>
 *   <li>校验新交易时，检查它对应的 6 个开关：
 *     <ul>
 *       <li>只要有任意 1 个是 {@code 0}：这笔 {@code txId} <b>100% 绝对没入过库</b>，直接跳过 SQLite 查询（零假阴性）。</li>
 *       <li>6 个全是 {@code 1}：可能重复（也有约 0.02% 概率是误报），再回落到 SQLite 精确查一次确认。</li>
 *     </ul>
 *   </li>
 *   <li>单个开关板写满（约 10 万条）会自动追加一块 2 倍大的新板子，老板子永不删除；
 *       总内存达到 32 MiB（约 1340 万条）后设置 {@code overflowed = true}，自动退回老办法每次查库，绝不 OOM 也不漏判。</li>
 * </ul>
 */
final class TxIdBloomFilter {

    /** 用于对普通 long[] 执行原子读（getVolatile）和原子按位或（getAndBitwiseOr），多线程拨开关不丢 bit。 */
    private static final VarHandle LONG_ARRAY = MethodHandles.arrayElementVarHandle(long[].class);
    /** 每个 UUID 拨 6 个开关，配合 20 bits/key，单段假阳性率约 0.02%（1 万笔新交易仅 ~2 次多余查库）。 */
    private static final int HASH_COUNT = 6;
    private static final int BITS_PER_KEY = 20;
    private static final int MIN_SEGMENT_BITS = 1 << 21;       // 初始单段 256 KiB（约装 10.4 万条）
    private static final long MAX_TOTAL_BYTES = 32L << 20;     // 总内存硬上限 32 MiB（约装 1340 万条）
    private static final int MAX_SEGMENT_BITS = 1 << 28;       // 单段最大 32 MiB（268,435,456 bit）
    private static final Segment[] EMPTY = new Segment[0];

    /** 追加式分段列表：只增不减，读线程无需加锁即可安全遍历。 */
    private volatile Segment[] segments = EMPTY;
    /** 超过 32 MiB 上限时置 true，此后 mightContain 恒返回 true（退回 SQLite 精确查询）。 */
    private volatile boolean overflowed;
    private long totalBytes;

    /** 单个位图分段（长度为 2 的幂，方便用位与 bitMask 替代取模 %）。 */
    private static final class Segment {
        final long[] words;
        final int bitMask;
        final long maxEntries;
        final LongAdder approxCount = new LongAdder();

        Segment(int numBits) {
            this.words = new long[numBits >>> 6]; // numBits / 64
            this.bitMask = numBits - 1;
            this.maxEntries = Math.max(1L, numBits / BITS_PER_KEY);
        }

        int numBits() {
            return bitMask + 1;
        }

        /** 把 (h1 + i*h2) 算出的 6 个开关拨成 1；先读后写，已为 1 时跳过原子写以减少缓存行抖动。 */
        void add(long h1, long h2) {
            boolean mutated = false;
            for (int i = 0; i < HASH_COUNT; i++) {
                int bit = (int) ((h1 + i * h2) & bitMask);
                int wordIdx = bit >>> 6;
                long mask = 1L << (bit & 63);
                long cur = (long) LONG_ARRAY.getVolatile(words, wordIdx);
                if ((cur & mask) == 0L) {
                    long prev = (long) LONG_ARRAY.getAndBitwiseOr(words, wordIdx, mask);
                    if ((prev & mask) == 0L) {
                        mutated = true;
                    }
                }
            }
            if (mutated) {
                approxCount.increment();
            }
        }

        /** 只要有 1 个开关还是 0 就立刻返回 false（肯定不在本段内）。 */
        boolean mightContain(long h1, long h2) {
            for (int i = 0; i < HASH_COUNT; i++) {
                int bit = (int) ((h1 + i * h2) & bitMask);
                long mask = 1L << (bit & 63);
                if (((long) LONG_ARRAY.getVolatile(words, bit >>> 6) & mask) == 0L) {
                    return false;
                }
            }
            return true;
        }
    }

    /** 开服载入历史幂等表时调用：按总行数一次分配好单块足够大的分段，避免启动期连续扩容。 */
    synchronized void preallocate(long expectedEntries) {
        if (expectedEntries <= 0L || segments.length > 0 || overflowed) {
            return;
        }
        long desiredBits = saturatingMultiply(expectedEntries, BITS_PER_KEY);
        int bits = MIN_SEGMENT_BITS;
        while (bits < MAX_SEGMENT_BITS && bits < desiredBits) {
            bits <<= 1;
        }
        long bytes = bits >>> 3;
        if (bytes > MAX_TOTAL_BYTES || expectedEntries > bits / BITS_PER_KEY) {
            overflowed = true;
            return;
        }
        totalBytes = bytes;
        segments = new Segment[]{new Segment(bits)};
    }

    boolean isOverflowed() {
        return overflowed;
    }

    /** 记录一笔即将持久化的交易 ID（必须在入队落盘之前调用，保证并发可见性）。 */
    void add(UUID txId) {
        if (overflowed) return;
        long h1 = mix1(txId);
        long h2 = mix2(txId);
        Segment[] cur = segments;
        Segment target;
        if (cur.length == 0) {
            target = grow(cur);
            if (target == null) return;
        } else {
            target = cur[cur.length - 1];
            // 每约 1024 次写入抽检一次容量，避免每次写入都调用 LongAdder.sum() 遍历计数单元
            if ((h1 & 0x3FFL) == 0L && target.approxCount.sum() >= target.maxEntries) {
                Segment grown = grow(cur);
                if (grown != null) {
                    target = grown;
                } else if (overflowed) {
                    return;
                }
            }
        }
        target.add(h1, h2);
    }

    /** 返回 false = 绝对未入库（可安全跳过查库）；返回 true = 可能已入库（需查 SQLite 确认）。 */
    boolean mightContain(UUID txId) {
        if (overflowed) return true;
        Segment[] cur = segments;
        if (cur.length == 0) return false;
        long h1 = mix1(txId);
        long h2 = mix2(txId);
        // 优先查最新分段，命中近期被 Caffeine 淘汰的记录更快
        for (int i = cur.length - 1; i >= 0; i--) {
            if (cur[i].mightContain(h1, h2)) {
                return true;
            }
        }
        return false;
    }

    /** 加锁追加一个 2 倍大小的新分段；若超出 32 MiB 总上限则优雅降级（overflowed = true）。 */
    private synchronized Segment grow(Segment[] expected) {
        if (overflowed) return null;
        if (segments != expected && segments.length > 0) {
            return segments[segments.length - 1];
        }
        int nextBits = segments.length == 0
                ? MIN_SEGMENT_BITS
                : Math.min(MAX_SEGMENT_BITS, segments[segments.length - 1].numBits() << 1);
        long nextBytes = nextBits >>> 3;
        while (totalBytes + nextBytes > MAX_TOTAL_BYTES && nextBits > MIN_SEGMENT_BITS) {
            nextBits >>>= 1;
            nextBytes = nextBits >>> 3;
        }
        if (totalBytes + nextBytes > MAX_TOTAL_BYTES) {
            overflowed = true;
            return null;
        }
        Segment created = new Segment(nextBits);
        Segment[] updated = Arrays.copyOf(segments, segments.length + 1);
        updated[updated.length - 1] = created;
        totalBytes += nextBytes;
        segments = updated;
        return created;
    }

    /** 双哈希第一路：打散 UUID 高 64 位。 */
    private static long mix1(UUID uuid) {
        return splitMix64(uuid.getMostSignificantBits() ^ 0x9E3779B97F4A7C15L);
    }

    /** 双哈希第二路：混合高低 64 位，末位强制置 1（奇数步长与 2 的幂容量互质，减少探测碰撞）。 */
    private static long mix2(UUID uuid) {
        return splitMix64(uuid.getLeastSignificantBits() ^ Long.rotateLeft(uuid.getMostSignificantBits(), 29)) | 1L;
    }

    /** 标准 SplitMix64 雪崩混合函数，保证顺序型 UUID（如 UUIDv7）也能均匀分布。 */
    private static long splitMix64(long z) {
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    private static long saturatingMultiply(long a, long b) {
        try {
            return Math.multiplyExact(a, b);
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }
}
