package lab7;

import io.reactivex.rxjava3.core.*;
import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.core.Observer;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.observables.ConnectableObservable;
import io.reactivex.rxjava3.schedulers.Schedulers;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Main {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== 1. Парадигми програмування ===");
        task1_1();
        task1_2();

        System.out.println("\n=== 2. Основи Observable та Observer ===");
        task2_1();
        task2_2();

        System.out.println("\n=== 3. Оператори ===");
        task3_1();
        task3_2();

        System.out.println("\n=== 4. Спеціалізовані Observable ===");
        task4_1();
        task4_2();

        System.out.println("\n=== 5. Асинхронні операції та Schedulers ===");
        task5_1();
        task5_2();

        System.out.println("\n=== 6. Контроль потоку та Backpressure ===");
        task6_1();
        task6_2();

        System.out.println("\n=== 7. Обробка помилок ===");
        task7_1();
        task7_2();

        // Затримка, щоб асинхронні операції (Schedulers) встигли завершитись
        Thread.sleep(10_000); 
    }

    // ==========================================
    // ЗАВДАННЯ 1
    // ==========================================
    enum Status { DELIVERED, PENDING, CANCELLED }
    record Order(String id, Status status, double amount) {}

    private static void task1_1() {
        System.out.println("--- 1.1 [ЛЕГКО] Рефакторинг ---");
        List<Order> orders = Arrays.asList(
                new Order("O-001", Status.DELIVERED, 1500.00),
                new Order("O-002", Status.PENDING, 300.00),
                new Order("O-003", Status.CANCELLED, 75.00),
                new Order("O-004", Status.DELIVERED, 2200.00),
                new Order("O-005", Status.PENDING, 450.00),
                new Order("O-006", Status.DELIVERED, 980.00)
        );

        long count = orders.stream().filter(o -> o.status() == Status.DELIVERED).count();
        double totalDelivered = orders.stream()
                .filter(o -> o.status() == Status.DELIVERED)
                .mapToDouble(Order::amount)
                .sum();

        System.out.println("Виконаних замовлень: " + count);
        System.out.println("Загальна сума: " + totalDelivered);
    }

    private static void task1_2() {
        System.out.println("\n--- 1.2 [СЕРЕДНЬО] Порівняння підходів ---");
        List<String> cities = Arrays.asList(
                "Київ", "Харків", "Одеса", "Дніпро", "Запоріжжя",
                "Кривий Ріг", "Миколаїв", "Херсон", "Кропивницький",
                "Черкаси", "Суми", "Хмельницький", "Чернівці", "Каховка"
        );

        System.out.println("[Імперативний]");
        List<String> filtered = new ArrayList<>();
        for (String c : cities) {
            if (c.startsWith("К")) filtered.add(c.toUpperCase());
        }
        Collections.sort(filtered);
        for (String c : filtered) System.out.println(c);

        System.out.println("[Stream API]");
        cities.stream()
                .filter(c -> c.startsWith("К"))
                .map(String::toUpperCase)
                .sorted()
                .forEach(System.out::println);

        System.out.println("[RxJava]");
        Observable.fromIterable(cities)
                .filter(c -> c.startsWith("К"))
                .map(String::toUpperCase)
                .sorted()
                .subscribe(System.out::println);
    }

    // ==========================================
    // ЗАВДАННЯ 2
    // ==========================================
    private static void task2_1() {
        System.out.println("--- 2.1 [ЛЕГКО] Перший Observable ---");
        Observable<String> atm = Observable.just(
                "Вставте картку", "Введіть PIN-код", "Оберіть суму: 500 грн",
                "Видача готівки...", "Дякуємо! Заберіть картку"
        );

        atm.doOnSubscribe(disposable -> System.out.println("[БАНКОМАТ] Сесію розпочато"))
           .subscribe(
                item -> System.out.println(">> " + item),
                error -> System.out.println("[БАНКОМАТ] Помилка: " + error.getMessage()),
                () -> System.out.println("[БАНКОМАТ] Сесію завершено")
           );
    }

    private static void task2_2() throws InterruptedException {
        System.out.println("\n--- 2.2 [СЕРЕДНЬО] Холодний vs Гарячий Observable ---");
        Observable<String> cold = Observable.zip(
                Observable.just("Динамо 2:1 Шахтар", "Шахтар 3:0 Металіст", "Ворскла 1:1 Зоря", "Дніпро 2:0 Рух", "Колос 0:1 Кривбас"),
                Observable.interval(500, TimeUnit.MILLISECONDS),
                (match, timer) -> match
        );

        ConnectableObservable<String> hot = cold.publish();
        hot.connect();

        hot.subscribe(match -> System.out.println("[Підписник 1] " + match));
        Thread.sleep(1200);
        hot.subscribe(match -> System.out.println("[Підписник 2] " + match));
        Thread.sleep(2000);
    }

    // ==========================================
    // ЗАВДАННЯ 3
    // ==========================================
    record Product(String name, double priceUsd) {}

    private static void task3_1() {
        System.out.println("\n--- 3.1 [ЛЕГКО] map() та filter() ---");
        List<Product> products = Arrays.asList(
                new Product("Навушники Sony", 49.99),
                new Product("Клавіатура Logitech", 129.00),
                new Product("Монітор LG 27\"", 399.00),
                new Product("USB-хаб Anker", 35.00),
                new Product("Веб-камера Logitech", 149.00),
                new Product("Килимок для миші", 18.00),
                new Product("SSD Samsung 1TB", 110.00)
        );

        Observable.fromIterable(products)
                .filter(p -> p.priceUsd() > 100)
                .map(p -> p.name() + " - " + String.format(Locale.US, "%.2f", p.priceUsd() * 41.5) + " грн (є в наявності)")
                .subscribe(System.out::println);
    }

    record FoodOrder(String orderId, List<String> items) {}

    private static void task3_2() {
        System.out.println("\n--- 3.2 [СЕРЕДНЬО] flatMap() та concatMap() ---");
        List<FoodOrder> orders = Arrays.asList(
                new FoodOrder("ZAM-01", Arrays.asList("Піца Маргарита", "Кола 0.5л")),
                new FoodOrder("ZAM-02", Arrays.asList("Борщ", "Вареники", "Компот")),
                new FoodOrder("ZAM-03", Arrays.asList("Суші-сет 20шт", "Місо-суп"))
        );

        System.out.println("[Частина А: flatMap]");
        Observable.fromIterable(orders)
                .flatMap(o -> Observable.fromIterable(o.items()))
                .subscribe(item -> System.out.println(">> " + item));

        System.out.println("[Частина В: concatMap з затримкою]");
        Observable.fromIterable(orders)
                .concatMap(o -> Observable.fromIterable(o.items()).delay(500, TimeUnit.MILLISECONDS))
                .subscribe(item -> System.out.println("concatMap >> " + item));
    }

    // ==========================================
    // ЗАВДАННЯ 4
    // ==========================================
    private static void task4_1() {
        System.out.println("\n--- 4.1 [ЛЕГКО] Single ---");
        getUserById(42).subscribe(
                res -> System.out.println("(+) Знайдено: " + res),
                err -> System.out.println("(-) Помилка: " + err.getMessage())
        );

        getUserById(-1).subscribe(
                res -> System.out.println("(+) Знайдено: " + res),
                err -> System.out.println("(-) Помилка: " + err.getMessage())
        );
    }

    private static Single<String> getUserById(int id) {
        if (id > 0) return Single.just("Користувач #" + id + ": Іван Франко");
        return Single.error(new IllegalArgumentException("ID не може бути від'ємним або нульовим"));
    }

    private static void task4_2() {
        System.out.println("\n--- 4.2 [СЕРЕДНЬО] Maybe та Completable ---");
        System.out.println("[Частина А - Maybe]");
        findInCache("user:1").defaultIfEmpty("Завантажено з БД").subscribe(
                res -> System.out.println("[КЕШ (+)] Знайдено: " + res),
                err -> System.out.println("[КЕШ (!)] Помилка: " + err.getMessage())
        );
        findInCache("user:2").defaultIfEmpty("Завантажено з БД").subscribe(
                res -> System.out.println("[КЕШ (-)] Кеш-міс. Значення: " + res)
        );
        findInCache("user:error").defaultIfEmpty("Завантажено з БД").subscribe(
                res -> System.out.println("[КЕШ (+)] " + res),
                err -> System.out.println("[КЕШ (!)] Помилка: " + err.getMessage())
        );

        System.out.println("\n[Частина В - Completable + andThen]");
        Completable validateInput = Completable.fromAction(() -> System.out.println("[ПОШУК] Перевірка даних...\n(+) Дані валідні"));
        Completable saveToDb = Completable.fromAction(() -> System.out.println("[DB] Збереження в БД...\n(+) Збережено"));
        Single<String> generateToken = Single.just("eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.demo");

        validateInput.andThen(saveToDb).andThen(generateToken)
                .subscribe(
                        token -> {
                            System.out.println("[ТОКЕН] Токен: " + token);
                            System.out.println("(+) Реєстрацію завершено успішно!");
                        },
                        err -> System.out.println("Помилка реєстрації")
                );
    }

    private static Maybe<String> findInCache(String key) {
        if (key.equals("user:1")) return Maybe.just("{'name': 'Леся', 'age':28}");
        if (key.equals("user:2")) return Maybe.empty();
        return Maybe.error(new RuntimeException("Redis недоступний"));
    }

    // ==========================================
    // ЗАВДАННЯ 5
    // ==========================================
    private static void task5_1() {
        System.out.println("\n--- 5.1 [ЛЕГКО] subscribeOn() та observeOn() ---");
        Observable.just("photo_1.jpg", "photo_2.jpg", "photo_3.jpg")
                .observeOn(Schedulers.io())
                .doOnNext(img -> {
                    Thread.sleep(1000);
                    System.out.println("[" + Thread.currentThread().getName() + "] [ЗАВАНТ] Завантаження: " + img);
                })
                .observeOn(Schedulers.computation())
                .doOnNext(img -> {
                    Thread.sleep(500);
                    System.out.println("[" + Thread.currentThread().getName() + "] [СТИСК] Стиснення: " + img);
                })
                .observeOn(Schedulers.trampoline())
                .subscribe(img -> System.out.println("[main] [ФОТО] Відображення: " + img));
    }

    record ServiceCall(String serviceName, int delayMs) {}

    private static void task5_2() {
        System.out.println("\n--- 5.2 [СЕРЕДНЬО] Паралельна обробка ---");
        List<ServiceCall> services = Arrays.asList(
                new ServiceCall("UserService", 800),
                new ServiceCall("OrderService", 1200),
                new ServiceCall("RecommendationService", 600)
        );

        long start = System.currentTimeMillis();
        Observable.fromIterable(services)
                .flatMap(s -> Observable.just(s)
                        .subscribeOn(Schedulers.io())
                        .map(call -> {
                            Thread.sleep(call.delayMs());
                            return "[" + Thread.currentThread().getName() + "] (+) " + call.serviceName() + " відповів за " + call.delayMs() + " мс";
                        })
                )
                .doOnComplete(() -> System.out.println("Загальний час (паралельно): ~" + (System.currentTimeMillis() - start) + " мс"))
                .subscribe(System.out::println);
    }

    // ==========================================
    // ЗАВДАННЯ 6
    // ==========================================
    private static void task6_1() {
        System.out.println("\n--- 6.1 [ЛЕГКО] debounce() ---");
        Observable<String> keystrokes = Observable.create(emitter -> {
            String[] inputs = {"К", "Ки", "Киї", "Київ", "Київ", "Київ К", "Київ Ки"};
            long[] delays = {50, 80, 120, 100, 400, 60, 350};
            for (int i = 0; i < inputs.length; i++) {
                emitter.onNext(inputs[i]);
                Thread.sleep(delays[i]);
            }
            emitter.onComplete();
        });

        keystrokes.debounce(300, TimeUnit.MILLISECONDS)
                .subscribe(res -> System.out.println("[ПОШУК] Запит до API: \"" + res + "\""));
    }

    private static void task6_2() {
        System.out.println("\n--- 6.2 [СЕРЕДНЬО] Flowable та Backpressure ---");
        System.out.println("[Частина А - buffer]");
        
        Observable<String> events = Observable.fromArray(
                "LOGIN:user1", "CLICK:btn_buy", "VIEW:product_42", "LOGIN:user2", "LOGOUT:user1",
                "CLICK:btn_cart", "VIEW:product_7", "LOGIN:user3", "CLICK:btn_pay", "LOGOUT:user2",
                "LOGIN:user4", "VIEW:product_1"
        );

        AtomicInteger batchNum = new AtomicInteger(1);
        events.buffer(5).subscribe(batch -> {
            System.out.println("[DB] Batch INSERT #" + batchNum.getAndIncrement() + ": " + batch);
        });

        System.out.println("\n[Частина В - Flowable BACKPRESSURE DROP]");
        Flowable.range(1, 1000)
                .onBackpressureDrop()
                .observeOn(Schedulers.io(), false, 1)
                .subscribe(
                        item -> Thread.sleep(10),
                        Throwable::printStackTrace,
                        () -> System.out.println("Обробку Flowable завершено. Частину відкинуто (DROP стратегія).")
                );
    }

    // ==========================================
    // ЗАВДАННЯ 7
    // ==========================================
    private static void task7_1() {
        System.out.println("\n--- 7.1 [ЛЕГКО] onErrorReturn та onErrorResumeNext ---");
        Observable<String> currencyService = Observable.create(emitter -> {
            emitter.onNext("USD -> UAH: 41.50");
            emitter.onNext("EUR -> UAH: 44.20");
            emitter.onError(new RuntimeException("Сервіс тимчасово недоступний"));
            emitter.onNext("GBP -> UAH: 52.10");
        });

        System.out.println("[Сценарій А: onErrorReturn]");
        currencyService.onErrorReturnItem("Використовується кешований курс: USD -> UAH: 41.00")
                .subscribe(System.out::println);

        System.out.println("\n[Сценарій В: onErrorResumeNext]");
        currencyService.onErrorResumeNext(err -> Observable.just("JPY -> UAH: 0.27", "PLN -> UAH: 10.30"))
                .subscribe(System.out::println);
    }

    private static void task7_2() {
        System.out.println("\n--- 7.2 [СЕРЕДНЬО] retry() з експоненційним backoff ---");
        AtomicInteger attemptCount = new AtomicInteger(0);
        Observable<String> unstableApiCall = Observable.create(emitter -> {
            int attempt = attemptCount.incrementAndGet();
            System.out.println("[ПОВТОР] Спроба #" + attempt);
            if (attempt < 4) {
                emitter.onError(new IOException("Connection timeout"));
            } else {
                emitter.onNext("(+) Відповідь API: {status: 'ok', data: [...]}");
                emitter.onComplete();
            }
        });

        unstableApiCall.retryWhen(errors ->
                errors.zipWith(Observable.range(1, 4), (error, attempt) -> attempt)
                        .flatMap(attempt -> {
                            long delay = (long) Math.pow(2, attempt - 1);
                            System.out.println("Очікуємо " + delay + " сек перед повтором...");
                            return Observable.timer(delay, TimeUnit.SECONDS);
                        })
        ).subscribe(
                System.out::println,
                err -> System.out.println("Помилка після всіх спроб: " + err.getMessage())
        );
    }
}