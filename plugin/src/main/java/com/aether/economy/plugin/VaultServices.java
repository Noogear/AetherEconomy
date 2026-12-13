package com.aether.economy.plugin;

import com.aether.economy.MoneyMath128;
import com.aether.economy.ledger.AccountId;
import com.aether.economy.ledger.CurrencySpec;
import com.aether.economy.ledger.EconomyLedgerService;
import com.aether.economy.ledger.LedgerLeg;
import com.aether.economy.ledger.MultiLegTransfer;
import com.aether.economy.ledger.TransferReceipt;
import com.aether.economy.ledger.TxChannel;
import org.bukkit.OfflinePlayer;
import org.bukkit.entity.Player;
import org.bukkit.plugin.ServicePriority;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.logging.Level;

/**
 * Zero-tick-stall Vault v1 &amp; VaultUnlocked (v2 + AsyncEconomy) provider backed by {@link SqliteLedger}.
 * Sync Vault methods execute directly against the &lt;50 us striped-lock hot memory ledger via
 * {@link EconomyLedgerService#executeAtomic(MultiLegTransfer)} without blocking on disk fsync.
 */
final class VaultServices {
    private final AetherEconomyPlugin plugin;
    private final SqliteLedger ledger;

    VaultServices(AetherEconomyPlugin plugin, SqliteLedger ledger) {
        this.plugin = plugin;
        this.ledger = ledger;
    }

    private CurrencySpec primary() {
        return ledger.currencies().primary();
    }

    private List<String> currencyKeys() {
        return ledger.currencies().all().stream().map(spec -> spec.id().key()).toList();
    }

    void register() {
        CurrencySpec configuredPrimary = ledger.currencies().all().stream()
                .filter(CurrencySpec::vaultPrimary)
                .findFirst()
                .orElse(null);
        if (configuredPrimary == null) {
            plugin.getLogger().info("No vault-primary currency configured; skipping Vault/VaultUnlocked registration.");
            return;
        }
        register("net.milkbowl.vault.economy", false);
        register("net.milkbowl.vault2.economy", true);
    }

    private void register(String namespace, boolean unlocked) {
        try {
            Class<?> type = Class.forName(namespace + ".Economy", false, getClass().getClassLoader());
            var api = new Responses(type, namespace, unlocked);
            Object async = unlocked ? asyncProvider(type, api) : null;
            Object provider = Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
                Object[] input = args == null ? new Object[0] : args;
                if (method.getDeclaringClass() == Object.class) return objectMethod(proxy, method, input);
                return unlocked ? unlocked(proxy, method, input, api, async, false) : legacy(proxy, method, input, api);
            });
            registerProvider(type, provider);
            plugin.getLogger().info("Registered " + namespace + ".Economy provider (primary=" + primary().id().key() + ").");
        } catch (ClassNotFoundException ignored) {
            // Optional plugin not installed.
        } catch (ReflectiveOperationException | LinkageError e) {
            plugin.getLogger().log(Level.WARNING, "Could not register " + namespace + " service", e);
        }
    }

    private <T> void registerProvider(Class<T> type, Object provider) {
        plugin.getServer().getServicesManager().register(type, type.cast(provider), plugin, ServicePriority.Highest);
    }

    private Object asyncProvider(Class<?> type, Responses api) throws ReflectiveOperationException {
        try {
            Class<?> async = Class.forName(type.getPackageName() + ".AsyncEconomy", false, type.getClassLoader());
            return Proxy.newProxyInstance(async.getClassLoader(), new Class<?>[]{async}, (proxy, method, args) -> {
                Object[] input = args == null ? new Object[0] : args;
                if (method.getDeclaringClass() == Object.class) return objectMethod(proxy, method, input);
                Object response = unlocked(proxy, method, input, api, null, true);
                return response instanceof CompletableFuture<?> future ? future : CompletableFuture.completedFuture(response);
            });
        } catch (ClassNotFoundException ignored) {
            return null;
        }
    }

    private Object objectMethod(Object proxy, Method method, Object[] args) {
        return switch (method.getName()) {
            case "toString" -> "AetherEconomy Vault service";
            case "hashCode" -> System.identityHashCode(proxy);
            case "equals" -> proxy == args[0];
            default -> throw new UnsupportedOperationException(method.getName());
        };
    }

    private Object legacy(Object proxy, Method method, Object[] args, Responses api) throws Throwable {
        CurrencySpec primarySpec = primary();
        return switch (method.getName()) {
            case "isEnabled" -> plugin.isEnabled();
            case "getName" -> plugin.getName();
            case "hasBankSupport" -> false;
            case "fractionalDigits" -> primarySpec.scale();
            case "format" -> formatDouble((double) args[0], primarySpec);
            case "currencyNamePlural", "currencyNameSingular" -> primarySpec.displayName();
            case "hasAccount", "createPlayerAccount" -> playerId(args[0]) != null;
            case "getBalance" -> balance(playerId(args[0]), primarySpec).doubleValue();
            case "has" -> affordable(playerId(args[0]), primarySpec, decimal(args[args.length - 1]));
            case "depositPlayer", "withdrawPlayer" -> {
                BigDecimal amount = decimal(args[args.length - 1]);
                var type = method.getName().equals("depositPlayer") ? Change.DEPOSIT : Change.WITHDRAW;
                yield api.response(changeSync("Vault", playerId(args[0]), primarySpec, amount, type));
            }
            case "getBanks" -> List.of();
            default -> method.isDefault()
                    ? InvocationHandler.invokeDefault(proxy, method, args)
                    : api.response(new Result(BigDecimal.ZERO, BigDecimal.ZERO, "NOT_IMPLEMENTED", "Shared banks are managed by AetherSky"));
        };
    }

    private Object unlocked(Object proxy, Method method, Object[] args, Responses api, Object async, boolean asynchronous)
            throws Throwable {
        String name = method.getName();
        return switch (name) {
            case "isEnabled" -> plugin.isEnabled();
            case "getName" -> plugin.getName();
            case "hasSharedAccountSupport" -> false;
            case "hasMultiCurrencySupport" -> currencyKeys().size() > 1;
            case "supportsAsync" -> async != null;
            case "async" -> Optional.ofNullable(async);
            case "fractionalDigits" -> currencyOptional(args, 1).map(CurrencySpec::scale).orElse(primary().scale());
            case "format" -> {
                BigDecimal value = BigDecimal.ZERO;
                CurrencySpec display = primary();
                for (int i = 0; i < args.length; i++) {
                    if (args[i] instanceof BigDecimal amount) {
                        value = amount;
                        display = currencyOptional(args, i + 1).orElse(primary());
                        break;
                    }
                }
                yield display.symbol() + value.setScale(display.scale(), RoundingMode.HALF_UP).toPlainString();
            }
            case "hasCurrency" -> args.length > 0 && args[0] instanceof String s && ledger.currencies().find(s).isPresent();
            case "getDefaultCurrency" -> primary().id().key();
            case "defaultCurrencyNamePlural", "defaultCurrencyNameSingular" -> primary().displayName();
            case "currencies" -> currencyKeys();
            case "createAccount" -> {
                boolean isPlayer = !(args[args.length - 1] instanceof Boolean flag) || flag;
                if (isPlayer && args[0] instanceof UUID id && args[1] instanceof String accountName) {
                    ledger.onPlayerJoin(id, accountName);
                    yield true;
                }
                yield false;
            }
            case "getUUIDNameMap" -> Map.of();
            case "getAccountName" -> args.length > 0 && args[0] instanceof UUID id
                    ? Optional.ofNullable(ledger.cachedPlayerName(id)) : Optional.empty();
            case "hasAccount" -> args.length > 0 && args[0] instanceof UUID;
            case "accountSupportsCurrency" -> args.length > 2 && args[1] instanceof UUID
                    && args[2] instanceof String s && ledger.currencies().find(s).isPresent();
            case "getBalance", "balance" -> balance((UUID) args[1], currencyOptional(args, 3).orElse(null));
            case "has" -> affordable((UUID) args[1], currencyOptional(args, args.length == 5 ? 3 : args.length).orElse(null),
                    decimal(args[args.length - 1]));
            case "deposit", "withdraw", "set", "canDeposit", "canWithdraw" -> {
                UUID owner = (UUID) args[1];
                var spec = currencyOptional(args, args.length == 5 ? 3 : args.length).orElse(null);
                BigDecimal amount = decimal(args[args.length - 1]);
                Change operation = switch (name) {
                    case "deposit", "canDeposit" -> Change.DEPOSIT;
                    case "withdraw", "canWithdraw" -> Change.WITHDRAW;
                    default -> Change.SET;
                };
                if (name.startsWith("can")) yield api.response(check(owner, spec, amount, operation));
                yield asynchronous
                        ? changeAsync((String) args[0], owner, spec, amount, operation).thenApply(api::responseUnchecked)
                        : api.response(changeSync((String) args[0], owner, spec, amount, operation));
            }
            case "transfer" -> {
                var spec = currencyOptional(args, args.length == 6 ? 4 : args.length).orElse(null);
                UUID from = (UUID) args[1];
                UUID to = (UUID) args[2];
                BigDecimal amount = decimal(args[args.length - 1]);
                yield asynchronous
                        ? transferAsync((String) args[0], from, to, spec, amount).thenApply(r -> api.multi(r, from, to))
                        : api.multi(transferSync((String) args[0], from, to, spec, amount), from, to);
            }
            case "accountsOwnedBy", "accountsWithOwnerOf", "accountsMemberOf", "accountsWithMembershipTo",
                 "accountsAccessTo", "accountsWithAccessTo" -> List.of();
            case "renameAccount", "deleteAccount", "createSharedAccount", "isAccountOwner", "setOwner",
                 "isAccountMember", "addAccountMember", "removeAccountMember", "hasAccountPermission",
                 "updateAccountPermission" -> false;
            default -> {
                if (method.isDefault()) {
                    yield InvocationHandler.invokeDefault(proxy, method, args);
                }
                throw new UnsupportedOperationException(method.toGenericString());
            }
        };
    }

    private UUID playerId(Object value) {
        if (value instanceof OfflinePlayer player) return player.getUniqueId();
        if (value instanceof String name) {
            Player online = plugin.getServer().getPlayerExact(name);
            if (online != null) return online.getUniqueId();
            OfflinePlayer cached = plugin.getServer().getOfflinePlayerIfCached(name);
            return cached == null ? null : cached.getUniqueId();
        }
        return null;
    }

    private Optional<CurrencySpec> currencyOptional(Object[] args, int slot) {
        if (slot >= args.length || args[slot] == null || "".equals(args[slot])) return Optional.of(primary());
        if (!(args[slot] instanceof String key)) return Optional.empty();
        return ledger.currencies().find(key);
    }

    private BigDecimal balance(UUID owner, CurrencySpec currency) {
        return owner == null || currency == null ? BigDecimal.ZERO
                : BigDecimal.valueOf(ledger.balanceMinor(AccountId.player(owner), currency.id()), currency.scale());
    }

    private boolean affordable(UUID owner, CurrencySpec spec, BigDecimal amount) {
        if (owner == null || spec == null || amount == null || amount.signum() < 0) return false;
        try {
            long units = minorRounded(spec, amount);
            return units <= ledger.balanceMinor(AccountId.player(owner), spec.id());
        } catch (ArithmeticException ex) {
            return false;
        }
    }

    private Result check(UUID owner, CurrencySpec spec, BigDecimal amount, Change operation) {
        if (owner == null || spec == null || amount == null || amount.signum() < 0) {
            return Result.failure(balance(owner, spec), "Invalid account, currency or amount");
        }
        long currentMinor = ledger.balanceMinor(AccountId.player(owner), spec.id());
        BigDecimal current = BigDecimal.valueOf(currentMinor, spec.scale());
        try {
            long units = minorRounded(spec, amount);
            boolean possible = switch (operation) {
                case WITHDRAW -> units <= currentMinor;
                case DEPOSIT -> units <= spec.maxBalanceMinor() - currentMinor;
                case SET -> units <= spec.maxBalanceMinor();
            };
            return possible ? Result.success(BigDecimal.valueOf(units, spec.scale()), current)
                    : Result.failure(current, "Balance or capacity exceeded");
        } catch (ArithmeticException ex) {
            return Result.failure(current, "Amount overflow");
        }
    }

    Result changeSync(String pluginName, UUID owner, CurrencySpec spec, BigDecimal amount, Change change) {
        if (owner == null || spec == null || amount == null || amount.signum() < 0) {
            return Result.failure(balance(owner, spec), "Invalid account, currency or amount");
        }
        long units;
        try {
            units = minorRounded(spec, amount);
        } catch (ArithmeticException e) {
            return Result.failure(balance(owner, spec), "Invalid amount");
        }
        AccountId account = AccountId.player(owner);
        return ledger.withAccountLock(account, () -> {
            long delta;
            if (change == Change.SET) {
                long before = ledger.balanceMinor(account, spec.id());
                delta = units - before;
            } else {
                delta = change == Change.DEPOSIT ? units : -units;
            }
            if (delta == 0L) {
                return Result.success(BigDecimal.ZERO, balance(owner, spec));
            }
            TransferReceipt receipt = ledger.executeAtomic(adjustment(pluginName, owner, spec, delta));
            if (!receipt.success()) {
                return Result.failure(balance(owner, spec), receipt.error() != null ? receipt.error().name() : "REJECTED");
            }
            return Result.success(BigDecimal.valueOf(Math.abs(delta), spec.scale()),
                    BigDecimal.valueOf(receipt.postBalancesMinor()[0], spec.scale()));
        });
    }

    CompletableFuture<Result> changeAsync(String pluginName, UUID owner, CurrencySpec spec, BigDecimal amount, Change change) {
        if (owner == null || spec == null || amount == null || amount.signum() < 0) {
            return CompletableFuture.completedFuture(Result.failure(balance(owner, spec), "Invalid account, currency or amount"));
        }
        long units;
        try {
            units = minorRounded(spec, amount);
        } catch (ArithmeticException e) {
            return CompletableFuture.completedFuture(Result.failure(balance(owner, spec), "Invalid amount"));
        }
        AccountId account = AccountId.player(owner);
        return ledger.withAccountLock(account, () -> {
            long delta = change == Change.SET ? units - ledger.balanceMinor(account, spec.id())
                    : (change == Change.DEPOSIT ? units : -units);
            if (delta == 0L) {
                return CompletableFuture.completedFuture(Result.success(BigDecimal.ZERO, balance(owner, spec)));
            }
            return ledger.submit(adjustment(pluginName, owner, spec, delta))
                    .thenApply(receipt -> receipt.success()
                            ? Result.success(BigDecimal.valueOf(Math.abs(delta), spec.scale()),
                                    BigDecimal.valueOf(receipt.postBalancesMinor()[0], spec.scale()))
                            : Result.failure(balance(owner, spec), receipt.error() != null ? receipt.error().name() : "REJECTED"))
                    .toCompletableFuture();
        });
    }

    private Transfer transferSync(String pluginName, UUID from, UUID to, CurrencySpec currency, BigDecimal amount) {
        if (from == null || to == null || from.equals(to) || currency == null || amount == null || amount.signum() < 0) {
            return new Transfer(Result.failure(balance(from, currency), "Invalid transfer"), balance(to, currency));
        }
        long units;
        try {
            units = minorRounded(currency, amount);
        } catch (ArithmeticException e) {
            return new Transfer(Result.failure(balance(from, currency), "Invalid amount"), balance(to, currency));
        }
        if (units == 0L) {
            return new Transfer(Result.success(BigDecimal.ZERO, balance(from, currency)), balance(to, currency));
        }
        TransferReceipt receipt = ledger.executeAtomic(new MultiLegTransfer(
                UUID.randomUUID(), TxChannel.VAULT_EXTERNAL, source(pluginName), from,
                List.of(leg(AccountId.player(from), currency, -units), leg(AccountId.player(to), currency, units)),
                false, null));
        if (!receipt.success()) {
            return new Transfer(Result.failure(balance(from, currency),
                    receipt.error() != null ? receipt.error().name() : "REJECTED"), balance(to, currency));
        }
        long[] post = receipt.postBalancesMinor();
        return new Transfer(
                Result.success(BigDecimal.valueOf(units, currency.scale()), BigDecimal.valueOf(post[0], currency.scale())),
                BigDecimal.valueOf(post[1], currency.scale()));
    }

    private CompletableFuture<Transfer> transferAsync(String pluginName, UUID from, UUID to, CurrencySpec currency, BigDecimal amount) {
        if (from == null || to == null || from.equals(to) || currency == null || amount == null || amount.signum() < 0) {
            return CompletableFuture.completedFuture(new Transfer(Result.failure(balance(from, currency), "Invalid transfer"), balance(to, currency)));
        }
        long units;
        try {
            units = minorRounded(currency, amount);
        } catch (ArithmeticException e) {
            return CompletableFuture.completedFuture(new Transfer(Result.failure(balance(from, currency), "Invalid amount"), balance(to, currency)));
        }
        if (units == 0L) {
            return CompletableFuture.completedFuture(new Transfer(Result.success(BigDecimal.ZERO, balance(from, currency)), balance(to, currency)));
        }
        return ledger.submit(new MultiLegTransfer(
                        UUID.randomUUID(), TxChannel.VAULT_EXTERNAL, source(pluginName), from,
                        List.of(leg(AccountId.player(from), currency, -units), leg(AccountId.player(to), currency, units)),
                        false, null))
                .thenApply(receipt -> {
                    if (!receipt.success()) {
                        return new Transfer(Result.failure(balance(from, currency),
                                receipt.error() != null ? receipt.error().name() : "REJECTED"), balance(to, currency));
                    }
                    long[] post = receipt.postBalancesMinor();
                    return new Transfer(
                            Result.success(BigDecimal.valueOf(units, currency.scale()), BigDecimal.valueOf(post[0], currency.scale())),
                            BigDecimal.valueOf(post[1], currency.scale()));
                }).toCompletableFuture();
    }

    private static MultiLegTransfer adjustment(String pluginName, UUID owner, CurrencySpec currency, long delta) {
        AccountId counter = delta > 0 ? AccountId.systemMint("vault") : AccountId.taxSink("vault");
        return new MultiLegTransfer(UUID.randomUUID(), TxChannel.VAULT_EXTERNAL, source(pluginName), owner,
                List.of(leg(AccountId.player(owner), currency, delta), leg(counter, currency, -delta)), false, null);
    }

    private static LedgerLeg leg(AccountId account, CurrencySpec currency, long delta) {
        return new LedgerLeg(account, currency.id(), delta, delta < 0L, currency.maxBalanceMinor());
    }

    private static String source(String name) { return name == null || name.isBlank() ? "Vault" : name; }

    private static long minorRounded(CurrencySpec currency, BigDecimal amount) {
        return amount.movePointRight(currency.scale()).setScale(0, RoundingMode.HALF_UP).longValueExact();
    }

    private static String formatDouble(double value, CurrencySpec spec) {
        if (!Double.isFinite(value)) return spec.symbol() + MoneyMath128.formatMinor(0L, spec.scale());
        try {
            long minor = MoneyMath128.fromDouble(value, spec.scale(), MoneyMath128.Rounding.HALF_UP);
            return spec.symbol() + MoneyMath128.formatMinor(minor, spec.scale());
        } catch (ArithmeticException ex) {
            return spec.symbol() + BigDecimal.valueOf(value).setScale(spec.scale(), RoundingMode.HALF_UP).toPlainString();
        }
    }

    private static BigDecimal decimal(Object value) {
        if (value instanceof BigDecimal amount) return amount;
        if (value instanceof Double amount && Double.isFinite(amount)) return BigDecimal.valueOf(amount);
        return null;
    }

    enum Change { DEPOSIT, WITHDRAW, SET }

    record Result(BigDecimal amount, BigDecimal balance, String type, String message) {
        static Result success(BigDecimal amount, BigDecimal balance) { return new Result(amount, balance, "SUCCESS", ""); }
        static Result failure(BigDecimal balance, String message) { return new Result(BigDecimal.ZERO, balance, "FAILURE", message); }
    }

    private record Transfer(Result source, BigDecimal destination) {}

    private static final class Responses {
        private final boolean unlocked;
        private final Constructor<?> single;
        private final Constructor<?> multi;
        private final Method addBalance;
        private final Map<String, Object> statuses = new java.util.HashMap<>();

        Responses(Class<?> api, String namespace, boolean unlocked) throws ReflectiveOperationException {
            this.unlocked = unlocked;
            ClassLoader loader = api.getClassLoader();
            Class<?> response = Class.forName(namespace + ".EconomyResponse", false, loader);
            Class<?> type = Class.forName(namespace + ".EconomyResponse$ResponseType", false, loader);
            var money = unlocked ? BigDecimal.class : double.class;
            single = response.getConstructor(money, money, type, String.class);
            for (Object value : type.getEnumConstants()) statuses.put(((Enum<?>) value).name(), value);
            Constructor<?> multiConstructor = null;
            Method setter = null;
            if (unlocked) {
                try {
                    Class<?> multiType = Class.forName(namespace + ".MultiEconomyResponse", false, loader);
                    multiConstructor = multiType.getConstructor(BigDecimal.class, type, String.class);
                    setter = multiType.getMethod("addBalance", UUID.class, BigDecimal.class);
                } catch (ClassNotFoundException ignored) {
                }
            }
            multi = multiConstructor;
            addBalance = setter;
        }

        Object response(Result result) throws ReflectiveOperationException {
            return unlocked
                    ? single.newInstance(result.amount(), result.balance(), statuses.get(result.type()), result.message())
                    : single.newInstance(result.amount().doubleValue(), result.balance().doubleValue(),
                            statuses.get(result.type()), result.message());
        }

        Object responseUnchecked(Result result) {
            try {
                return response(result);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        }

        Object multi(Transfer transfer, UUID from, UUID to) {
            try {
                var result = transfer.source();
                Object response = multi.newInstance(result.amount(), statuses.get(result.type()), result.message());
                if (from != null) addBalance.invoke(response, from, result.balance());
                if (to != null) addBalance.invoke(response, to, transfer.destination());
                return response;
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        }
    }
}
