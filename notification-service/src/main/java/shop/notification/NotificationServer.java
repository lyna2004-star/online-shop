
package shop.notification;

import io.grpc.Server;
import io.grpc.ServerBuilder;

public class NotificationServer {

    public static void main(String[] args) throws Exception {

        int port = Integer.parseInt(
            System.getenv().getOrDefault("PORT", "9095")
        );

        Server server = ServerBuilder.forPort(port)
                .addService(new NotificationServiceImpl())
                .build()
                .start();

        System.out.println(
            "Notification Service started on port " + port
        );

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Stopping Notification Service...");
            server.shutdown();
        }));

        server.awaitTermination();
    }
}
