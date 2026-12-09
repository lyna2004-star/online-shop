package shop.order;

import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import shop.analytics.AnalyticsServiceGrpc;
import shop.analytics.EventsSummary;
import shop.analytics.ItemLine;
import shop.analytics.ShopEvent;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

// Sends events to the analytics service WITHOUT making the caller wait.
// Events go into a queue, and a background thread sends them in batches (client streaming).
// If analytics is down, the events are lost but orders keep working.
public final class AnalyticsPublisher {

    private static final BlockingQueue<ShopEvent> QUEUE = new LinkedBlockingQueue<>(1000);
    private static volatile AnalyticsServiceGrpc.AnalyticsServiceStub stub;

    private AnalyticsPublisher() { }

    public static void start(ManagedChannel channel) {
        stub = AnalyticsServiceGrpc.newStub(channel);
        Thread worker = new Thread(AnalyticsPublisher::run, "analytics-publisher");
        worker.setDaemon(true);
        worker.start();
    }

    // Never blocks: if the queue is full the event is dropped
    public static void publish(String type, String orderId, double amount, Map<String, Integer> items) {
        if (stub == null) {
            return;
        }
        ShopEvent.Builder b = ShopEvent.newBuilder()
                .setType(type)
                .setOrderId(orderId)
                .setAmount(amount)
                .setTimestampMs(System.currentTimeMillis());
        items.forEach((product, qty) ->
                b.addItems(ItemLine.newBuilder().setProductId(product).setQuantity(qty)));
        if (!QUEUE.offer(b.build())) {
            System.err.println("WARNING: analytics queue full, event dropped for " + orderId);
        }
    }

    private static void run() {
        while (true) {
            try {
                List<ShopEvent> batch = new ArrayList<>();
                batch.add(QUEUE.take());          // waits for the first event
                QUEUE.drainTo(batch, 99);         // then takes what else is waiting
                send(batch);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    private static void send(List<ShopEvent> batch) throws InterruptedException {
        CountDownLatch done = new CountDownLatch(1);
        try {
            StreamObserver<ShopEvent> out = stub
                    .withDeadlineAfter(3, TimeUnit.SECONDS)
                    .sendEvents(new StreamObserver<EventsSummary>() {
                        @Override
                        public void onNext(EventsSummary s) { }

                        @Override
                        public void onError(Throwable t) {
                            System.err.println("WARNING: analytics unavailable ("
                                    + Status.fromThrowable(t).getCode() + "), "
                                    + batch.size() + " event(s) lost");
                            done.countDown();
                        }

                        @Override
                        public void onCompleted() {
                            done.countDown();
                        }
                    });
            for (ShopEvent e : batch) {
                out.onNext(e);
            }
            out.onCompleted();
            done.await(4, TimeUnit.SECONDS);
        } catch (RuntimeException e) {
            System.err.println("WARNING: could not send events to analytics: " + e.getMessage());
        }
    }
}