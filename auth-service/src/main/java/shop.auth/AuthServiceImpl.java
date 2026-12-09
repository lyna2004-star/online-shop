
package shop.auth;


import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.UUID;

import org.mindrot.jbcrypt.BCrypt;

public class AuthServiceImpl extends AuthServiceGrpc.AuthServiceImplBase {

    @Override
    public void register(RegisterRequest request,
                         StreamObserver<AuthResponse> responseObserver) {

        String username = request.getUsername();
        String email = request.getEmail();
        String password = request.getPassword();
        String role = request.getRole().toUpperCase();

        if (username.isBlank() || email.isBlank() || password.isBlank()
                || password.length() < 6) {
            responseObserver.onError(
                Status.INVALID_ARGUMENT
                    .withDescription("Invalid registration data. Password must contain at least 6 characters.")
                    .asRuntimeException());
            return;
        }

        if (!role.equals("STUDENT") && !role.equals("COMPANY")
                && !role.equals("ADMIN")) {
            responseObserver.onError(
                Status.INVALID_ARGUMENT.withDescription("Invalid role")
                    .asRuntimeException());
            return;
        }

        try (Connection con = Db.getConnection()) {
            String token = UUID.randomUUID().toString();
            String hashedPassword = BCrypt.hashpw(password, BCrypt.gensalt());

            String sql = """
                INSERT INTO users(username, email, password_hash, role, token)
                VALUES (?, ?, ?, ?, ?)
                RETURNING id
                """;

            try (PreparedStatement ps = con.prepareStatement(sql)) {
                ps.setString(1, username);
                ps.setString(2, email);
                ps.setString(3, hashedPassword);
                ps.setString(4, role);
                ps.setString(5, token);

                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();

                    AuthResponse response = AuthResponse.newBuilder()
                        .setSuccess(true)
                        .setMessage("Registration successful")
                        .setUserId(String.valueOf(rs.getLong("id")))
                        .setUsername(username)
                        .setRole(role)
                        .setToken(token)
                        .build();

                    responseObserver.onNext(response);
                    responseObserver.onCompleted();
                }
            }
        } catch (Exception e) {
            responseObserver.onError(
                Status.ALREADY_EXISTS
                    .withDescription("Username or email already exists")
                    .asRuntimeException());
        }
    }

    @Override
    public void login(LoginRequest request,
                      StreamObserver<AuthResponse> responseObserver) {

        try (Connection con = Db.getConnection()) {
            String sql = """
                SELECT id, username, password_hash, role
                FROM users
                WHERE username = ?
                """;

            try (PreparedStatement ps = con.prepareStatement(sql)) {
                ps.setString(1, request.getUsername());

                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next() ||
                        !BCrypt.checkpw(request.getPassword(),
                                        rs.getString("password_hash"))) {
                        responseObserver.onError(
                            Status.UNAUTHENTICATED
                                .withDescription("Invalid username or password")
                                .asRuntimeException());
                        return;
                    }

                    String token = UUID.randomUUID().toString();

                    try (PreparedStatement update = con.prepareStatement(
                            "UPDATE users SET token = ? WHERE id = ?")) {
                        update.setString(1, token);
                        update.setLong(2, rs.getLong("id"));
                        update.executeUpdate();
                    }

                    AuthResponse response = AuthResponse.newBuilder()
                        .setSuccess(true)
                        .setMessage("Login successful")
                        .setUserId(String.valueOf(rs.getLong("id")))
                        .setUsername(rs.getString("username"))
                        .setRole(rs.getString("role"))
                        .setToken(token)
                        .build();

                    responseObserver.onNext(response);
                    responseObserver.onCompleted();
                }
            }
        } catch (Exception e) {
            responseObserver.onError(
                Status.INTERNAL
                    .withDescription("Login failed")
                    .withCause(e)
                    .asRuntimeException());
        }
    }
}
