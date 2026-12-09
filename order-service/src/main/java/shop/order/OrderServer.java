package shop.order;

import com.zaxxer.hikari.HikariDataSource;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import shop.catalog.CatalogServiceGrpc;
import shop.inventory.InventoryServiceGrpc;
import shop.payment.PaymentServiceGrpc;

import java.util.concurrent.TimeUnit;

public class OrderServer {

    private static String env(String key, String def) {
        return System.getenv().getOrDefault(key, def);
    }

    // round_robin: spreads the calls between all the copies of a service
    private static ManagedChannel channel(String host, String port) {
        return ManagedChannelBuilder
                .forTarget("dns:///" + host + ":" + port)
                .defaultLoadBalancingPolicy("round_robin")
                .usePlaintext()
                .build();
    }

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(env("PORT", "9092"));
        long timeoutMs = Long.parseLong(env("CALL_TIMEOUT_MS", "2000"));
        long paymentTimeoutMs = Long.parseLong(env("PAYMENT_TIMEOUT_MS", "3000"));

        HikariDataSource ds = Db.connect();          // waits for PostgreSQL
        OrderServiceImpl.initSchema(ds);

        ManagedChannel inventoryChannel = channel(
                env("INVENTORY_HOST", "localhost"), env("INVENTORY_PORT", "9091"));
        ManagedChannel catalogChannel = channel(
                env("CATALOG_HOST", "localhost"), env("CATALOG_PORT", "9090"));
        ManagedChannel paymentChannel = channel(
                env("PAYMENT_HOST", "localhost"), env("PAYMENT_PORT", "9093"));
        ManagedChannel analyticsChannel = channel(
                env("ANALYTICS_HOST", "localhost"), env("ANALYTICS_PORT", "9095"));

        // Asynchronous events towards the statistics service
        AnalyticsPublisher.start(analyticsChannel);

        Server server = ServerBuilder.forPort(port)
                .addService(new OrderServiceImpl(
                        InventoryServiceGrpc.newBlockingStub(inventoryChannel),
                        CatalogServiceGrpc.newBlockingStub(catalogChannel),
                        PaymentServiceGrpc.newBlockingStub(paymentChannel),
                        timeoutMs, paymentTimeoutMs, ds))
                .build()
                .start();

        System.out.println("Order service on port " + port);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down order service...");
            server.shutdown();
            try {
                if (!server.awaitTermination(10, TimeUnit.SECONDS)) server.shutdownNow();
                inventoryChannel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
                catalogChannel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
                paymentChannel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
                analyticsChannel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                server.shutdownNow();
            }
            ds.close();
        }));

        server.awaitTermination();
    }
}