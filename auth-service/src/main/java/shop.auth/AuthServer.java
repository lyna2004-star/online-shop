
package shop.auth;

import io.grpc.Server;
import io.grpc.ServerBuilder;

public class AuthServer {

    public static void main(String[] args) throws Exception {

        int port = Integer.parseInt(
            System.getenv().getOrDefault("PORT", "9094"));

        Server server = ServerBuilder
            .forPort(port)
            .addService(new AuthServiceImpl())
            .build()
            .start();

        System.out.println("Auth Service started on port " + port);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Stopping Auth Service...");
            server.shutdown();
        }));

        server.awaitTermination();
    }
}
