package shop.order;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import shop.catalog.CatalogServiceGrpc;
import shop.catalog.GetProductRequest;
import shop.catalog.Product;
import shop.inventory.InventoryServiceGrpc;
import shop.inventory.ReserveRequest;
import shop.inventory.ReserveResponse;
import shop.payment.PayRequest;
import shop.payment.PayResponse;
import shop.payment.PaymentServiceGrpc;
import shop.payment.RefundRequest;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

public class OrderServiceImpl extends OrderServiceGrpc.OrderServiceImplBase {

    private static final int MAX_ATTEMPTS = 3;

    private final InventoryServiceGrpc.InventoryServiceBlockingStub inventory;
    private final CatalogServiceGrpc.CatalogServiceBlockingStub catalog;
    private final PaymentServiceGrpc.PaymentServiceBlockingStub payment;
    private final long timeoutMs;
    private final long paymentTimeoutMs;
    private final DataSource ds;

    public OrderServiceImpl(InventoryServiceGrpc.InventoryServiceBlockingStub inventory,
                            CatalogServiceGrpc.CatalogServiceBlockingStub catalog,
                            PaymentServiceGrpc.PaymentServiceBlockingStub payment,
                            long timeoutMs, long paymentTimeoutMs, DataSource ds) {
        this.inventory = inventory;
        this.catalog = catalog;
        this.payment = payment;
        this.timeoutMs = timeoutMs;
        this.paymentTimeoutMs = paymentTimeoutMs;
        this.ds = ds;
    }

    // Creates the tables. The advisory lock stops two replicas starting together from racing.
    public static void initSchema(DataSource ds) throws SQLException {
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            s.execute("SELECT pg_advisory_lock(1002)");
            try {
                s.execute("CREATE TABLE IF NOT EXISTS orders ("
                        + "order_id TEXT PRIMARY KEY, customer_id TEXT NOT NULL, status TEXT NOT NULL, "
                        + "message TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now())");
                s.execute("CREATE INDEX IF NOT EXISTS orders_customer_idx ON orders (customer_id)");
                s.execute("CREATE TABLE IF NOT EXISTS order_items ("
                        + "order_id TEXT NOT NULL REFERENCES orders (order_id), "
                        + "product_id TEXT NOT NULL, quantity INT NOT NULL, "
                        + "PRIMARY KEY (order_id, product_id))");
            } finally {
                s.execute("SELECT pg_advisory_unlock(1002)");
            }
        }
    }

    @Override
    public void placeOrder(PlaceOrderRequest req, StreamObserver<OrderResponse> out) {
        if (req.getCustomerId().isEmpty() || req.getItemsCount() == 0) {
            out.onError(Status.INVALID_ARGUMENT
                    .withDescription("customer_id and at least one item are required")
                    .asRuntimeException());
            return;
        }

        // Merge duplicate products (reservations are keyed by order + product)
        Map<String, Integer> items = new LinkedHashMap<>();
        for (OrderItem it : req.getItemsList()) {
            if (it.getProductId().isEmpty() || it.getQuantity() <= 0) {
                out.onError(Status.INVALID_ARGUMENT
                        .withDescription("Each item needs a product_id and a quantity > 0")
                        .asRuntimeException());
                return;
            }
            items.merge(it.getProductId(), it.getQuantity(), Integer::sum);
        }

        String orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8);
        List<String> attempted = new ArrayList<>();
        String refusal = null;          // business reason, if the order is not accepted
        String status = "CONFIRMED";
        boolean paid = false;

        // Step 1: prices, asked to the catalog (nothing is reserved yet)
        double total = 0;
        try {
            for (Map.Entry<String, Integer> e : items.entrySet()) {
                String productId = e.getKey();
                Product p = withRetry(() -> catalog
                        .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                        .getProduct(GetProductRequest.newBuilder().setProductId(productId).build()));
                total += p.getPrice() * e.getValue();
            }
        } catch (StatusRuntimeException ex) {
            if (ex.getStatus().getCode() == Status.Code.NOT_FOUND) {
                refusal = ex.getStatus().getDescription();      // unknown product: reject
                status = "REJECTED";
            } else {
                out.onError(Status.UNAVAILABLE
                        .withDescription("Catalog unavailable (" + ex.getStatus().getCode()
                                + "), order not placed")
                        .asRuntimeException());
                return;
            }
        }

        // Step 2: reserve the stock
        if (refusal == null) {
            try {
                for (Map.Entry<String, Integer> e : items.entrySet()) {
                    String productId = e.getKey();
                    int quantity = e.getValue();
                    attempted.add(productId);
                    ReserveResponse r = withRetry(() -> inventory
                            .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                            .reserveStock(reserveRequest(orderId, productId, quantity)));
                    if (!r.getSuccess()) {
                        refusal = productId + ": " + r.getMessage();
                        status = "REJECTED";
                        break;
                    }
                }
            } catch (StatusRuntimeException ex) {
                Status.Code code = ex.getStatus().getCode();
                if (code == Status.Code.NOT_FOUND) {
                    refusal = ex.getStatus().getDescription();
                    status = "REJECTED";
                } else {
                    // technical failure (inventory down or too slow): the order was NOT placed
                    rollback(orderId, attempted, items);
                    out.onError(Status.UNAVAILABLE
                            .withDescription("Inventory unavailable (" + code + "), order not placed")
                            .asRuntimeException());
                    return;
                }
            }
        }

        // Step 3: payment
        if (refusal == null) {
            double amount = total;
            try {
                PayResponse pr = withRetry(() -> payment
                        .withDeadlineAfter(paymentTimeoutMs, TimeUnit.MILLISECONDS)
                        .pay(PayRequest.newBuilder()
                                .setOrderId(orderId)
                                .setCustomerId(req.getCustomerId())
                                .setAmount(amount)
                                .build()));
                if (pr.getSuccess()) {
                    paid = true;
                } else {
                    refusal = pr.getMessage();
                    status = "PAYMENT_FAILED";
                }
            } catch (StatusRuntimeException ex) {
                // technical failure of the payment service: undo everything
                rollback(orderId, attempted, items);
                refund(orderId);
                out.onError(Status.UNAVAILABLE
                        .withDescription("Payment unavailable (" + ex.getStatus().getCode()
                                + "), order not placed")
                        .asRuntimeException());
                return;
            }
        }

        if (refusal != null) {
            rollback(orderId, attempted, items);   // release the stock reserved for this order
        }

        OrderResponse response = OrderResponse.newBuilder()
                .setOrderId(orderId)
                .setCustomerId(req.getCustomerId())
                .addAllItems(toItems(items))
                .setStatus(status)
                .setMessage(refusal == null
                        ? String.format("Order confirmed and paid (total %.2f)", total)
                        : refusal)
                .build();

        try {
            saveOrder(response);
        } catch (SQLException e) {
            System.err.println("Database error while saving " + orderId + ": " + e.getMessage());
            // Do not keep stock reserved, or money taken, for an order we could not record
            if (refusal == null) {
                rollback(orderId, attempted, items);
            }
            if (paid) {
                refund(orderId);
            }
            out.onError(Status.UNAVAILABLE
                    .withDescription("Order database unavailable, order not placed")
                    .asRuntimeException());
            return;
        }

        // Event for the statistics service (asynchronous: never blocks the order)
        if (refusal == null) {
            AnalyticsPublisher.publish("ORDER_CONFIRMED", orderId, total, items);
        } else if (status.equals("PAYMENT_FAILED")) {
            AnalyticsPublisher.publish("PAYMENT_FAILED", orderId, total, items);
        }
        out.onNext(response);
        out.onCompleted();
    }

    @Override
    public void cancelOrder(CancelOrderRequest req, StreamObserver<OrderResponse> out) {
        if (req.getOrderId().isEmpty() || req.getCustomerId().isEmpty()) {
            out.onError(Status.INVALID_ARGUMENT
                    .withDescription("order_id and customer_id are required")
                    .asRuntimeException());
            return;
        }

        String orderId = req.getOrderId();
        Map<String, Integer> items = new LinkedHashMap<>();
        String current = null;
        int changed;

        try (Connection c = ds.getConnection()) {
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT status FROM orders WHERE order_id = ? AND customer_id = ?")) {
                ps.setString(1, orderId);
                ps.setString(2, req.getCustomerId());
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) current = rs.getString(1);
                }
            }
            if (current == null) {
                out.onError(Status.NOT_FOUND
                        .withDescription("Order not found: " + orderId)
                        .asRuntimeException());
                return;
            }
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT product_id, quantity FROM order_items WHERE order_id = ?")) {
                ps.setString(1, orderId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) items.put(rs.getString(1), rs.getInt(2));
                }
            }
            // Only one caller can move the order from CONFIRMED to CANCELLED
            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE orders SET status = 'CANCELLED', message = 'Order cancelled' "
                            + "WHERE order_id = ? AND status = 'CONFIRMED'")) {
                ps.setString(1, orderId);
                changed = ps.executeUpdate();
            }
        } catch (SQLException e) {
            System.err.println("Database error while cancelling " + orderId + ": " + e.getMessage());
            out.onError(Status.UNAVAILABLE.withDescription("Database unavailable").asRuntimeException());
            return;
        }

        if (changed == 0) {
            out.onError(Status.FAILED_PRECONDITION
                    .withDescription("Order " + orderId + " cannot be cancelled (status " + current + ")")
                    .asRuntimeException());
            return;
        }

        // Give the money back, then the stock (both operations are idempotent)
        refund(orderId);
        rollback(orderId, new ArrayList<>(items.keySet()), items);
        AnalyticsPublisher.publish("ORDER_CANCELLED", orderId, 0, items);

        out.onNext(OrderResponse.newBuilder()
                .setOrderId(orderId)
                .setCustomerId(req.getCustomerId())
                .addAllItems(toItems(items))
                .setStatus("CANCELLED")
                .setMessage("Order cancelled, payment refunded, stock released")
                .build());
        out.onCompleted();
    }
    
    // Client streaming: receives many orders on one call, answers once at the end
    @Override
    public StreamObserver<PlaceOrderRequest> batchPlaceOrders(StreamObserver<BatchResponse> out) {
        return new StreamObserver<PlaceOrderRequest>() {
            private final List<OrderResponse> results = new ArrayList<>();

            @Override
            public void onNext(PlaceOrderRequest request) {
                // Reuse placeOrder: capture its answer instead of sending it to the client
                final OrderResponse[] answer = new OrderResponse[1];
                final String[] error = new String[1];
                placeOrder(request, new StreamObserver<OrderResponse>() {
                    @Override public void onNext(OrderResponse o) { answer[0] = o; }
                    @Override public void onError(Throwable t) {
                        Status s = Status.fromThrowable(t);
                        error[0] = s.getCode() + ": " + s.getDescription();
                    }
                    @Override public void onCompleted() { }
                });
                if (answer[0] != null) {
                    results.add(answer[0]);
                } else {
                    // one failed order must not stop the others
                    results.add(OrderResponse.newBuilder()
                            .setCustomerId(request.getCustomerId())
                            .addAllItems(request.getItemsList())
                            .setStatus("ERROR")
                            .setMessage(error[0] == null ? "Unknown error" : error[0])
                            .build());
                }
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Batch interrupted by the client: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                int confirmed = 0;
                for (OrderResponse r : results) {
                    if (r.getStatus().equals("CONFIRMED")) confirmed++;
                }
                out.onNext(BatchResponse.newBuilder()
                        .setTotal(results.size())
                        .setConfirmed(confirmed)
                        .setFailed(results.size() - confirmed)
                        .addAllResults(results)
                        .build());
                out.onCompleted();
            }
        };
    }
    
    private void saveOrder(OrderResponse o) throws SQLException {
        try (Connection c = ds.getConnection()) {
            c.setAutoCommit(false);
            try {
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO orders (order_id, customer_id, status, message) VALUES (?, ?, ?, ?)")) {
                    ps.setString(1, o.getOrderId());
                    ps.setString(2, o.getCustomerId());
                    ps.setString(3, o.getStatus());
                    ps.setString(4, o.getMessage());
                    ps.executeUpdate();
                }
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO order_items (order_id, product_id, quantity) VALUES (?, ?, ?)")) {
                    for (OrderItem it : o.getItemsList()) {
                        ps.setString(1, o.getOrderId());
                        ps.setString(2, it.getProductId());
                        ps.setInt(3, it.getQuantity());
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        }
    }

    @Override
    public void listOrders(ListOrdersRequest req, StreamObserver<OrderResponse> out) {
        String sql = "SELECT o.order_id, o.status, o.message, i.product_id, i.quantity "
                + "FROM orders o LEFT JOIN order_items i ON i.order_id = o.order_id "
                + "WHERE o.customer_id = ? ORDER BY o.created_at, o.order_id";
        Map<String, OrderResponse.Builder> result = new LinkedHashMap<>();
        try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, req.getCustomerId());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String id = rs.getString(1);
                    OrderResponse.Builder b = result.get(id);
                    if (b == null) {
                        String msg = rs.getString(3);
                        b = OrderResponse.newBuilder()
                                .setOrderId(id)
                                .setCustomerId(req.getCustomerId())
                                .setStatus(rs.getString(2))
                                .setMessage(msg == null ? "" : msg);
                        result.put(id, b);
                    }
                    String productId = rs.getString(4);
                    if (productId != null) {
                        b.addItems(OrderItem.newBuilder()
                                .setProductId(productId).setQuantity(rs.getInt(5)));
                    }
                }
            }
        } catch (SQLException e) {
            System.err.println("Database error: " + e.getMessage());
            out.onError(Status.UNAVAILABLE.withDescription("Database unavailable").asRuntimeException());
            return;
        }
        result.values().forEach(b -> out.onNext(b.build()));
        out.onCompleted();
    }

    // Undo every reservation attempted for this order (release is idempotent, so over-releasing is safe)
    private void rollback(String orderId, List<String> attempted, Map<String, Integer> items) {
        for (String productId : attempted) {
            int quantity = items.get(productId);
            try {
                withRetry(() -> inventory
                        .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                        .releaseStock(reserveRequest(orderId, productId, quantity)));
            } catch (StatusRuntimeException e) {
                // Known limitation: stock stays reserved until a reconciliation mechanism exists
                System.err.println("WARNING: could not release " + productId
                        + " for " + orderId + ": " + e.getStatus());
            }
        }
    }

    // Best effort: a refund that fails is only logged (refund is idempotent in the payment service)
    private void refund(String orderId) {
        try {
            withRetry(() -> payment
                    .withDeadlineAfter(paymentTimeoutMs, TimeUnit.MILLISECONDS)
                    .refund(RefundRequest.newBuilder().setOrderId(orderId).build()));
        } catch (StatusRuntimeException e) {
            System.err.println("WARNING: could not refund " + orderId + ": " + e.getStatus());
        }
    }

    // Retries only transient failures. Safe because reserve, release, pay and refund are idempotent.
    private <T> T withRetry(Supplier<T> call) {
        StatusRuntimeException last = null;
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try {
                return call.get();
            } catch (StatusRuntimeException e) {
                Status.Code c = e.getStatus().getCode();
                if (c != Status.Code.UNAVAILABLE && c != Status.Code.DEADLINE_EXCEEDED) {
                    throw e;
                }
                last = e;
                try { Thread.sleep(200L * attempt); }
                catch (InterruptedException ie) { Thread.currentThread().interrupt(); break; }
            }
        }
        throw last;
    }

    private static ReserveRequest reserveRequest(String orderId, String productId, int qty) {
        return ReserveRequest.newBuilder()
                .setOrderId(orderId).setProductId(productId).setQuantity(qty).build();
    }

    private static List<OrderItem> toItems(Map<String, Integer> items) {
        List<OrderItem> list = new ArrayList<>();
        items.forEach((p, q) -> list.add(OrderItem.newBuilder().setProductId(p).setQuantity(q).build()));
        return list;
    }
}