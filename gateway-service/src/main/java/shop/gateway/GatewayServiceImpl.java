

package shop.gateway;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

// Auth
import shop.auth.AuthServiceGrpc;
import shop.auth.RegisterRequest;
import shop.auth.LoginRequest;
import shop.auth.AuthResponse;

// Catalog
import shop.catalog.CatalogServiceGrpc;
import shop.catalog.GetProductRequest;
import shop.catalog.ListProductsRequest;
import shop.catalog.Product;

// Inventory
import shop.inventory.InventoryServiceGrpc;
import shop.inventory.StockRequest;
import shop.inventory.StockResponse;
import shop.inventory.ReserveRequest;
import shop.inventory.ReserveResponse;

// Order
import shop.order.OrderServiceGrpc;
import shop.order.PlaceOrderRequest;
import shop.order.ListOrdersRequest;
import shop.order.CancelOrderRequest;
import shop.order.OrderResponse;
import shop.order.BatchResponse;

// Payment
import shop.payment.PaymentServiceGrpc;
import shop.payment.PayRequest;
import shop.payment.PayResponse;
import shop.payment.RefundRequest;
import shop.payment.RefundResponse;

// Notification
import shop.notification.NotificationServiceGrpc;
import shop.notification.NotificationRequest;
import shop.notification.NotificationResponse;

public class GatewayServiceImpl
        extends GatewayServiceGrpc.GatewayServiceImplBase {

    private final ManagedChannel authChannel =
        createChannel("AUTH_HOST", "auth", "AUTH_PORT", 9094);

    private final ManagedChannel catalogChannel =
        createChannel("CATALOG_HOST", "catalog-service", "CATALOG_PORT", 9090);

    private final ManagedChannel inventoryChannel =
        createChannel("INVENTORY_HOST", "inventory-service", "INVENTORY_PORT", 9091);

    private final ManagedChannel orderChannel =
        createChannel("ORDER_HOST", "order-service", "ORDER_PORT", 9092);

    private final ManagedChannel paymentChannel =
        createChannel("PAYMENT_HOST", "payment-service", "PAYMENT_PORT", 9093);

    private final ManagedChannel notificationChannel =
    		createChannel("NOTIFICATION_HOST", "notification", "NOTIFICATION_GRPC_PORT", 9095);

    private static ManagedChannel createChannel(
            String hostEnv, String defaultHost,
            String portEnv, int defaultPort) {

        String host = System.getenv().getOrDefault(hostEnv, defaultHost);

        int port = Integer.parseInt(
            System.getenv().getOrDefault(
                portEnv, String.valueOf(defaultPort)
            )
        );

        return ManagedChannelBuilder
                .forAddress(host, port)
                .usePlaintext()
                .build();
    }

    // ================= AUTH =================

    @Override
    public void register(RegisterRequest request,
            StreamObserver<AuthResponse> responseObserver) {

        AuthServiceGrpc.newStub(authChannel)
                .register(request, responseObserver);
    }

    @Override
    public void login(LoginRequest request,
            StreamObserver<AuthResponse> responseObserver) {

        AuthServiceGrpc.newStub(authChannel)
                .login(request, responseObserver);
    }

    // ================= CATALOG =================

    @Override
    public void getProduct(GetProductRequest request,
            StreamObserver<Product> responseObserver) {

        CatalogServiceGrpc.newStub(catalogChannel)
                .getProduct(request, responseObserver);
    }

    @Override
    public void listProducts(ListProductsRequest request,
            StreamObserver<Product> responseObserver) {

        CatalogServiceGrpc.newStub(catalogChannel)
                .listProducts(request, responseObserver);
    }

    // ================= INVENTORY =================

    @Override
    public void checkStock(StockRequest request,
            StreamObserver<StockResponse> responseObserver) {

        InventoryServiceGrpc.newStub(inventoryChannel)
                .checkStock(request, responseObserver);
    }

    @Override
    public void reserveStock(ReserveRequest request,
            StreamObserver<ReserveResponse> responseObserver) {

        InventoryServiceGrpc.newStub(inventoryChannel)
                .reserveStock(request, responseObserver);
    }

    @Override
    public void releaseStock(ReserveRequest request,
            StreamObserver<ReserveResponse> responseObserver) {

        InventoryServiceGrpc.newStub(inventoryChannel)
                .releaseStock(request, responseObserver);
    }

    // ================= ORDER =================

    @Override
    public void placeOrder(PlaceOrderRequest request,
            StreamObserver<OrderResponse> responseObserver) {

        OrderServiceGrpc.newStub(orderChannel)
                .placeOrder(request, responseObserver);
    }

    @Override
    public void listOrders(ListOrdersRequest request,
            StreamObserver<OrderResponse> responseObserver) {

        OrderServiceGrpc.newStub(orderChannel)
                .listOrders(request, responseObserver);
    }

    @Override
    public void cancelOrder(CancelOrderRequest request,
            StreamObserver<OrderResponse> responseObserver) {

        OrderServiceGrpc.newStub(orderChannel)
                .cancelOrder(request, responseObserver);
    }

    @Override
    public StreamObserver<PlaceOrderRequest> batchPlaceOrders(
            StreamObserver<BatchResponse> responseObserver) {

        return OrderServiceGrpc.newStub(orderChannel)
                .batchPlaceOrders(responseObserver);
    }

    // ================= PAYMENT =================

    @Override
    public void pay(PayRequest request,
            StreamObserver<PayResponse> responseObserver) {

        PaymentServiceGrpc.newStub(paymentChannel)
                .pay(request, responseObserver);
    }

    @Override
    public void refund(RefundRequest request,
            StreamObserver<RefundResponse> responseObserver) {

        PaymentServiceGrpc.newStub(paymentChannel)
                .refund(request, responseObserver);
    }

    // ================= NOTIFICATION =================

    @Override
    public void sendNotification(NotificationRequest request,
            StreamObserver<NotificationResponse> responseObserver) {

        NotificationServiceGrpc.newStub(notificationChannel)
                .sendNotification(request, responseObserver);
    }
}
