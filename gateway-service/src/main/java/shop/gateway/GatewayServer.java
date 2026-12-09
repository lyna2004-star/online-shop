
package shop.gateway;

import io.grpc.Server;
import io.grpc.ServerBuilder;

public class GatewayServer {

    public static void main(String[] args) throws Exception {

        int port = Integer.parseInt(
            System.getenv().getOrDefault("PORT", "9090")
        );

        Server server = ServerBuilder
                .forPort(port)
                .addService(new GatewayServiceImpl())
                .build()
                .start();

        System.out.println("API Gateway started on port " + port);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Stopping API Gateway...");
            server.shutdown();
        }));

        server.awaitTermination();
    }
}
