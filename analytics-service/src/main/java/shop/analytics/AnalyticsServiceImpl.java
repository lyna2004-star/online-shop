package shop.analytics;

import io.grpc.stub.StreamObserver;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

// Statistics are kept in memory: they are lost when the pod is replaced (known limitation).
public class AnalyticsServiceImpl extends AnalyticsServiceGrpc.AnalyticsServiceImplBase {

    private long confirmed;
    private long cancelled;
    private long paymentsFailed;
    private double revenue;
    private final Map<String, Long> unitsSold = new HashMap<>();
    private final Deque<Long> recentOrders = new ArrayDeque<>();   // arrival time of confirmed orders

    // Amount of each confirmed order (needed to subtract it when the order is cancelled)
    private final Map<String, Double> orderAmounts = new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Double> eldest) {
            return size() > 10000;
        }
    };

    // Client streaming: many events arrive on the same call
    @Override
    public StreamObserver<ShopEvent> sendEvents(StreamObserver<EventsSummary> responseObserver) {
        return new StreamObserver<ShopEvent>() {
            private int received;

            @Override
            public void onNext(ShopEvent event) {
                apply(event);
                received++;
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Event stream interrupted: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                responseObserver.onNext(EventsSummary.newBuilder().setReceived(received).build());
                responseObserver.onCompleted();
            }
        };
    }

    private synchronized void apply(ShopEvent e) {
        switch (e.getType()) {
            case "ORDER_CONFIRMED" -> {
                confirmed++;
                revenue += e.getAmount();
                orderAmounts.put(e.getOrderId(), e.getAmount());
                recentOrders.addLast(System.currentTimeMillis());
                for (ItemLine it : e.getItemsList()) {
                    unitsSold.merge(it.getProductId(), (long) it.getQuantity(), Long::sum);
                }
            }
            case "ORDER_CANCELLED" -> {
                cancelled++;
                double amount = e.getAmount() > 0
                        ? e.getAmount()
                        : orderAmounts.getOrDefault(e.getOrderId(), 0.0);
                orderAmounts.remove(e.getOrderId());
                revenue -= amount;
                for (ItemLine it : e.getItemsList()) {
                    unitsSold.merge(it.getProductId(), -(long) it.getQuantity(), Long::sum);
                }
            }
            case "PAYMENT_FAILED" -> paymentsFailed++;
            default -> System.err.println("Unknown event type: " + e.getType());
        }
    }

    // Unary
    @Override
    public void getStats(StatsRequest request, StreamObserver<StatsResponse> responseObserver) {
        responseObserver.onNext(buildStats());
        responseObserver.onCompleted();
    }

    private synchronized StatsResponse buildStats() {
        long limit = System.currentTimeMillis() - 60_000;
        while (!recentOrders.isEmpty() && recentOrders.peekFirst() < limit) {
            recentOrders.removeFirst();
        }

        StatsResponse.Builder b = StatsResponse.newBuilder()
                .setOrdersConfirmed(confirmed)
                .setOrdersCancelled(cancelled)
                .setPaymentsFailed(paymentsFailed)
                .setRevenue(revenue)
                .setOrdersLastMinute(recentOrders.size());

        unitsSold.entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                .limit(5)
                .forEach(en -> b.addBestSellers(ProductStat.newBuilder()
                        .setProductId(en.getKey())
                        .setUnitsSold(en.getValue())));

        return b.build();
    }
}