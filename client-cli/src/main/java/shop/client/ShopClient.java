
package shop.client;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Scanner;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import shop.analytics.AnalyticsServiceGrpc;
import shop.analytics.EventsSummary;
import shop.analytics.ItemLine;
import shop.analytics.ProductStat;
import shop.analytics.ShopEvent;
import shop.analytics.StatsRequest;
import shop.analytics.StatsResponse;
import shop.auth.AuthResponse;
import shop.auth.LoginRequest;
import shop.auth.RegisterRequest;
import shop.catalog.CatalogServiceGrpc;
import shop.catalog.GetProductRequest;
import shop.catalog.ListProductsRequest;
import shop.catalog.Product;
import shop.catalog.SearchProductsRequest;
import shop.catalog.SearchProductsResponse;
import shop.gateway.GatewayServiceGrpc;
import shop.inventory.InventoryServiceGrpc;
import shop.inventory.StockRequest;
import shop.notification.NotificationRequest;
import shop.notification.NotificationResponse;
import shop.order.BatchResponse;
import shop.order.CancelOrderRequest;
import shop.order.ListOrdersRequest;
import shop.order.OrderItem;
import shop.order.OrderResponse;
import shop.order.OrderServiceGrpc;
import shop.order.PlaceOrderRequest;
import shop.tracking.TrackingCommand;
import shop.tracking.TrackingEvent;
import shop.tracking.TrackingServiceGrpc;
public class ShopClient {

    private static final long TIMEOUT_S = 5;
    private static final Scanner SCANNER = new Scanner(System.in);

    private static CatalogServiceGrpc.CatalogServiceBlockingStub catalog;
    private static InventoryServiceGrpc.InventoryServiceBlockingStub inventory;
    private static OrderServiceGrpc.OrderServiceBlockingStub orders;
    private static GatewayServiceGrpc.GatewayServiceBlockingStub gateway;

    public static void main(String[] args) throws Exception {

        ManagedChannel catalogCh = channel("CATALOG", 19090);
        ManagedChannel inventoryCh = channel("INVENTORY", 19091);
        ManagedChannel orderCh = channel("ORDER", 19092);

        // Gateway connection through Kubernetes port-forward
        ManagedChannel gatewayCh = ManagedChannelBuilder
                .forAddress("127.0.0.1", 9090)
                .usePlaintext()
                .build();

        catalog = CatalogServiceGrpc.newBlockingStub(catalogCh);
        inventory = InventoryServiceGrpc.newBlockingStub(inventoryCh);
        orders = OrderServiceGrpc.newBlockingStub(orderCh);
        gateway = GatewayServiceGrpc.newBlockingStub(gatewayCh);

        try {

            if (args.length > 0) {
                execute(args);
            } else {
                interactive();
            }

        } finally {

            for (ManagedChannel ch :
                    List.of(catalogCh, inventoryCh, orderCh, gatewayCh)) {

                ch.shutdown().awaitTermination(3, TimeUnit.SECONDS);
            }
        }
    }

    // Address of each direct service
    private static ManagedChannel channel(String name, int defaultPort) {

        String host = System.getenv().getOrDefault(name + "_HOST", "localhost");

        int port = Integer.parseInt(
                System.getenv().getOrDefault(name + "_PORT",
                        String.valueOf(defaultPort)));

        return ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
    }

    private static void interactive() {

        System.out.println("Online shop client. Type 'help' for commands, 'quit' to exit.");

        Scanner in = SCANNER;

        while (true) {

            System.out.print("shop> ");

            if (!in.hasNextLine()) {
                break;
            }

            String line = in.nextLine().trim();

            if (line.isEmpty()) {
                continue;
            }

            if (line.equals("quit") || line.equals("exit")) {
                break;
            }

            execute(line.split("\\s+"));
        }
    }

    private static void execute(String[] t) {

        try {

            switch (t[0]) {

                case "help" -> help();

                // Authentication
                case "register" -> {
                    need(t, 5,
                            "register <username> <email> <password> <role>");
                    register(t);
                }

                case "login" -> {
                    need(t, 3,
                            "login <username> <password>");
                    login(t);
                }

                // Catalog
                case "products" -> listProducts();
                
                case "track" -> {
                    need(t, 2, "track <orderId>");
                    track(t[1]);
                }
                case "events" -> sendSampleEvents();
                case "stats" -> showStats();
                case "load" -> load(t);

                case "product" -> {
                    need(t, 2, "product <id>");
                    showProduct(t[1]);
                }
                case "search" -> search(t);

                // Inventory
                case "stock" -> {
                    need(t, 2, "stock <id>");
                    showStock(t[1]);
                }

                // Orders
                case "order" -> {
                    need(t, 3, "order <customer> <productId:qty> ...");
                    placeOrder(t);
                }

                case "orders" -> {
                    need(t, 2, "orders <customer>");
                    listOrders(t[1]);
                }

                case "cancel" -> {
                    need(t, 3, "cancel <customer> <orderId>");
                    cancelOrder(t[1], t[2]);
                }

                case "batch" -> {
                    need(t, 3, "batch <customer> <id:qty> [<id:qty> ...]");
                    batchOrders(t);
                }

                // Notification
                case "notify" -> {
                    need(t, 4, "notify <userId> <type> <message>");
                    sendNotification(t);
                }

                default ->
                    System.out.println(
                            "Unknown command '" + t[0] + "'. Type 'help'.");
            }

        } catch (IllegalArgumentException e) {

            System.out.println("Usage error: " + e.getMessage());

        } catch (StatusRuntimeException e) {

            printError(e);
        }
    }

    private static void help() {

        System.out.println("""
                Commands:

                  register <username> <email> <password> <role>
                  login <username> <password>
                  products                              list all products
                  product <id>                          show one product
                                    track <orderId>                       follow a delivery live (pause, resume, status, stop)
                                                      events                                send 3 sample events to analytics (client streaming)
                  stats                                 show the statistics
                                    load [seconds] [threads]              generate load on the catalog (test autoscaling)
                                    search [keyword|-] [category|-] [page] [size]   search products ("-" = no filter)
                  stock <id>                            show product stock
                  order <customer> <id:qty> [...]       place an order
                  orders <customer>                     list customer orders
                  cancel <customer> <orderId>           cancel an order
                  batch <customer> <id:qty> [...]        create multiple orders
                  notify <userId> <type> <message>      send notification
                  quit                                  exit
                """);
    }

    // ================= AUTHENTICATION =================

    private static void register(String[] t) {

        RegisterRequest request = RegisterRequest.newBuilder()
                .setUsername(t[1])
                .setEmail(t[2])
                .setPassword(t[3])
                .setRole(t[4])
                .build();

        AuthResponse response = gateway
                .withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                .register(request);

        System.out.println("Success: " + response.getSuccess());
        System.out.println("Message: " + response.getMessage());
        System.out.println("User ID: " + response.getUserId());
    }

    private static void login(String[] t) {

        LoginRequest request = LoginRequest.newBuilder()
                .setUsername(t[1])
                .setPassword(t[2])
                .build();

        AuthResponse response = gateway
                .withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                .login(request);

        System.out.println("Success: " + response.getSuccess());
        System.out.println("Message: " + response.getMessage());
        System.out.println("User ID: " + response.getUserId());
        System.out.println("Username: " + response.getUsername());
        System.out.println("Role: " + response.getRole());
        System.out.println("Token: " + response.getToken());
    }

    // ================= CATALOG =================

    private static void listProducts() {

        Iterator<Product> it = catalog
                .withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                .listProducts(ListProductsRequest.getDefaultInstance());

        System.out.printf("%-5s %-22s %10s  %s%n",
                "ID", "NAME", "PRICE", "CATEGORY");

        while (it.hasNext()) {

            Product p = it.next();

            System.out.printf("%-5s %-22s %10.2f  %s%n",
                    p.getId(), p.getName(), p.getPrice(), p.getCategory());
        }
    }

    private static void showProduct(String id) {

        Product p = catalog
                .withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                .getProduct(
                        GetProductRequest.newBuilder()
                                .setProductId(id)
                                .build());

        System.out.println(p.getId() + " | " + p.getName() + " | "
                + p.getPrice() + " | " + p.getCategory()
                + "\n  " + p.getDescription());
    }

    // ================= SEARCH =================

    // search [keyword|-] [category|-] [page] [pageSize]   ("-" means "no filter")
    private static void search(String[] t) {

        String keyword = t.length > 1 && !t[1].equals("-") ? t[1] : "";
        String category = t.length > 2 && !t[2].equals("-") ? t[2] : "";
        int page = 0;
        int size = 2;

        try {
            if (t.length > 3) page = Integer.parseInt(t[3]);
            if (t.length > 4) size = Integer.parseInt(t[4]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("page and pageSize must be numbers");
        }

        SearchProductsResponse r = catalog
                .withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                .searchProducts(SearchProductsRequest.newBuilder()
                        .setKeyword(keyword)
                        .setCategory(category)
                        .setPage(page)
                        .setPageSize(size)
                        .build());

        System.out.println("Page " + r.getPage() + " of " + r.getTotalPages()
                + " (" + r.getTotal() + " results, " + r.getPageSize() + " per page)");

        for (Product p : r.getProductsList()) {
            System.out.println("  " + p.getId() + " | " + p.getName() + " | "
                    + p.getPrice() + " | " + p.getCategory());
        }
    }
    
    // ================= TRACKING (bidirectional streaming) =================

    private static TrackingCommand trackingCommand(String orderId, String action) {
        return TrackingCommand.newBuilder()
                .setOrderId(orderId)
                .setAction(action)
                .build();
    }

    private static void track(String orderId) {

        ManagedChannel ch = channel("TRACKING", 19094);
        CountDownLatch done = new CountDownLatch(1);

        StreamObserver<TrackingCommand> sender = TrackingServiceGrpc.newStub(ch)
                .track(new StreamObserver<TrackingEvent>() {

                    @Override
                    public void onNext(TrackingEvent e) {
                        System.out.println("  [" + e.getProgress() + "%] " + e.getStatus()
                                + " - " + e.getLocation() + " (" + e.getMessage() + ")");
                    }

                    @Override
                    public void onError(Throwable t) {
                        Status s = Status.fromThrowable(t);
                        System.out.println("Tracking error: " + s.getCode()
                                + " " + s.getDescription());
                        done.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        System.out.println("Tracking finished.");
                        done.countDown();
                    }
                });

        System.out.println("Tracking " + orderId
                + ". Type: pause, resume, status, stop (press Enter to leave once finished)");

        try {
            sender.onNext(trackingCommand(orderId, "START"));

            while (done.getCount() > 0 && SCANNER.hasNextLine()) {
                String line = SCANNER.nextLine().trim().toLowerCase();
                if (line.isEmpty()) {
                    continue;
                }
                if (!List.of("pause", "resume", "status", "stop").contains(line)) {
                    System.out.println("Unknown command. Use: pause, resume, status, stop");
                    continue;
                }
                sender.onNext(trackingCommand(orderId, line.toUpperCase()));
                if (line.equals("stop")) {
                    break;
                }
            }

            done.await(3, TimeUnit.SECONDS);
            sender.onCompleted();

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            // the stream was already closed by the server
        } finally {
            try {
                ch.shutdown().awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
    
    // ================= ANALYTICS =================

    private static ShopEvent sampleEvent(String type, String orderId,
                                         double amount, String product, int qty) {
        return ShopEvent.newBuilder()
                .setType(type)
                .setOrderId(orderId)
                .setAmount(amount)
                .addItems(ItemLine.newBuilder().setProductId(product).setQuantity(qty))
                .setTimestampMs(System.currentTimeMillis())
                .build();
    }

    // Client streaming test: three events sent on ONE call, one answer at the end
    private static void sendSampleEvents() {

        ManagedChannel ch = channel("ANALYTICS", 19095);
        CountDownLatch done = new CountDownLatch(1);

        try {
            StreamObserver<ShopEvent> sender = AnalyticsServiceGrpc.newStub(ch)
                    .withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                    .sendEvents(new StreamObserver<EventsSummary>() {

                        @Override
                        public void onNext(EventsSummary s) {
                            System.out.println("Analytics received " + s.getReceived() + " events");
                        }

                        @Override
                        public void onError(Throwable t) {
                            System.out.println("Analytics error: " + Status.fromThrowable(t).getCode()
                                    + " " + Status.fromThrowable(t).getDescription());
                            done.countDown();
                        }

                        @Override
                        public void onCompleted() {
                            done.countDown();
                        }
                    });

            sender.onNext(sampleEvent("ORDER_CONFIRMED", "DEMO-1", 49.0, "p2", 2));
            sender.onNext(sampleEvent("ORDER_CONFIRMED", "DEMO-2", 799.99, "p1", 1));
            sender.onNext(sampleEvent("PAYMENT_FAILED", "DEMO-3", 1599.98, "p1", 2));
            sender.onCompleted();

            done.await(TIMEOUT_S, TimeUnit.SECONDS);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            ch.shutdown();
        }
    }

    private static void showStats() {

        ManagedChannel ch = channel("ANALYTICS", 19095);

        try {
            StatsResponse s = AnalyticsServiceGrpc.newBlockingStub(ch)
                    .withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                    .getStats(StatsRequest.getDefaultInstance());

           	 System.out.println("Orders confirmed:   " + s.getOrdersConfirmed());
            System.out.println("Orders cancelled:   " + s.getOrdersCancelled());
            System.out.println("Payments failed:    " + s.getPaymentsFailed());
            System.out.printf("Revenue:            %.2f%n", s.getRevenue());
            System.out.println("Orders last minute: " + s.getOrdersLastMinute());
            System.out.println("Best sellers:");
            for (ProductStat p : s.getBestSellersList()) {
                System.out.println("  " + p.getProductId() + " -> " + p.getUnitsSold() + " units");
            }
        } finally {
            ch.shutdown();
        }
    }
    
    // ================= LOAD TEST =================

    // Hammers the catalog with search requests from several threads for a given time
    private static void load(String[] t) {

        int seconds = 120;
        int threads = 16;
        try {
            if (t.length > 1) seconds = Integer.parseInt(t[1]);
            if (t.length > 2) threads = Integer.parseInt(t[2]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("seconds and threads must be numbers");
        }

        final long end = System.currentTimeMillis() + seconds * 1000L;
        AtomicInteger ok = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(threads);

        System.out.println("Load: " + threads + " threads for " + seconds + " seconds...");

        for (int i = 0; i < threads; i++) {
            pool.submit(() -> {
                while (System.currentTimeMillis() < end) {
                    try {
                        catalog.withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                                .searchProducts(SearchProductsRequest.newBuilder()
                                        .setKeyword("a").setPageSize(5).build());
                        ok.incrementAndGet();
                    } catch (StatusRuntimeException e) {
                        failed.incrementAndGet();
                    }
                }
            });
        }

        pool.shutdown();
        try {
            pool.awaitTermination(seconds + 30L, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        System.out.println("Done: " + ok.get() + " requests succeeded, "
                + failed.get() + " failed ("
                + (ok.get() / Math.max(seconds, 1)) + " requests/second)");
    }
    
    // ================= INVENTORY =================

    private static void showStock(String id) {

        int q = inventory
                .withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                .checkStock(
                        StockRequest.newBuilder()
                                .setProductId(id)
                                .build())
                .getQuantity();

        System.out.println("Stock of " + id + ": " + q);
    }

    // ================= PLACE ORDER =================

    private static void placeOrder(String[] t) {

        List<OrderItem> items = new ArrayList<>();

        for (String spec : Arrays.copyOfRange(t, 2, t.length)) {

            String[] parts = spec.split(":");

            if (parts.length != 2) {

                throw new IllegalArgumentException(
                        "bad item '" + spec + "', expected id:qty");
            }

            try {

                items.add(OrderItem.newBuilder()
                        .setProductId(parts[0])
                        .setQuantity(Integer.parseInt(parts[1]))
                        .build());

            } catch (NumberFormatException e) {

                throw new IllegalArgumentException(
                        "quantity is not a number in '" + spec + "'");
            }
        }

        OrderResponse r = orders
                .withDeadlineAfter(TIMEOUT_S * 2, TimeUnit.SECONDS)
                .placeOrder(
                        PlaceOrderRequest.newBuilder()
                                .setCustomerId(t[1])
                                .addAllItems(items)
                                .build());

        System.out.println(r.getOrderId() + " -> "
                + r.getStatus() + ": " + r.getMessage());
    }

    // ================= LIST ORDERS =================

    private static void listOrders(String customer) {

        Iterator<OrderResponse> it = orders
                .withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                .listOrders(
                        ListOrdersRequest.newBuilder()
                                .setCustomerId(customer)
                                .build());

        boolean any = false;

        while (it.hasNext()) {

            OrderResponse o = it.next();
            any = true;

            StringBuilder sb = new StringBuilder();

            o.getItemsList().forEach(i ->
                    sb.append(i.getProductId())
                      .append('x')
                      .append(i.getQuantity())
                      .append(' '));

            System.out.println(o.getOrderId() + " | "
                    + o.getStatus() + " | " + sb
                    + " | " + o.getMessage());
        }

        if (!any) {
            System.out.println("No orders for " + customer);
        }
    }

    // ================= BATCH ORDERS =================

    private static void batchOrders(String[] t) {

        List<PlaceOrderRequest> requests = new ArrayList<>();

        for (String spec : Arrays.copyOfRange(t, 2, t.length)) {

            String[] parts = spec.split(":");

            if (parts.length != 2) {

                throw new IllegalArgumentException(
                        "bad item '" + spec + "', expected id:qty");
            }

            try {

                requests.add(
                        PlaceOrderRequest.newBuilder()
                                .setCustomerId(t[1])
                                .addItems(
                                        OrderItem.newBuilder()
                                                .setProductId(parts[0])
                                                .setQuantity(Integer.parseInt(parts[1])))
                                .build());

            } catch (NumberFormatException e) {

                throw new IllegalArgumentException(
                        "quantity is not a number in '" + spec + "'");
            }
        }

        CountDownLatch done = new CountDownLatch(1);

        OrderServiceGrpc.OrderServiceStub async =
                OrderServiceGrpc.newStub(orders.getChannel())
                        .withDeadlineAfter(TIMEOUT_S * 2, TimeUnit.SECONDS);

        StreamObserver<PlaceOrderRequest> sender =
                async.batchPlaceOrders(new StreamObserver<BatchResponse>() {

                    @Override
                    public void onNext(BatchResponse r) {

                        System.out.println("Batch: " + r.getConfirmed()
                                + " confirmed, " + r.getFailed()
                                + " not confirmed (out of " + r.getTotal() + ")");

                        for (OrderResponse o : r.getResultsList()) {

                            System.out.println("  " + o.getOrderId()
                                    + " -> " + o.getStatus()
                                    + ": " + o.getMessage());
                        }
                    }

                    @Override
                    public void onError(Throwable e) {

                        System.out.println("Batch error: "
                                + Status.fromThrowable(e).getDescription());

                        done.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        done.countDown();
                    }
                });

        for (PlaceOrderRequest r : requests) {
            sender.onNext(r);
        }

        sender.onCompleted();

        try {

            done.await(TIMEOUT_S * 2, TimeUnit.SECONDS);

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();
        }
    }

    // ================= CANCEL ORDER =================

    private static void cancelOrder(String customer, String orderId) {

        OrderResponse r = orders
                .withDeadlineAfter(TIMEOUT_S * 2, TimeUnit.SECONDS)
                .cancelOrder(
                        CancelOrderRequest.newBuilder()
                                .setCustomerId(customer)
                                .setOrderId(orderId)
                                .build());

        System.out.println(r.getOrderId() + " -> "
                + r.getStatus() + ": " + r.getMessage());
    }

    // ================= NOTIFICATION =================

    private static void sendNotification(String[] t) {

        String message = String.join(" ",
                Arrays.copyOfRange(t, 3, t.length));

        NotificationRequest request = NotificationRequest.newBuilder()
                .setUserId(t[1])
                .setType(t[2])
                .setMessage(message)
                .build();

        NotificationResponse response = gateway
                .withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                .sendNotification(request);

        System.out.println("Success: " + response.getSuccess());
        System.out.println("Message: " + response.getMessage());
    }

    // ================= ERROR HANDLING =================

    private static void printError(StatusRuntimeException e) {

        Status s = e.getStatus();

        switch (s.getCode()) {

            case UNAVAILABLE ->
                System.out.println("Service unavailable: "
                        + s.getDescription() + " (is the service running?)");

            case DEADLINE_EXCEEDED ->
                System.out.println("The service took too long to answer (timeout).");

            default ->
                System.out.println("Error " + s.getCode()
                        + ": " + s.getDescription());
        }
    }

    // ================= VALIDATION =================

    private static void need(String[] t, int n, String usage) {

        if (t.length < n) {
            throw new IllegalArgumentException(usage);
        }
    }
}

