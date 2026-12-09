
package shop.auth;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.Statement;

public class Db {

    private static final HikariDataSource ds;

    static {
        HikariConfig config = new HikariConfig();

        config.setJdbcUrl("jdbc:postgresql://" +
            System.getenv().getOrDefault("DB_HOST", "localhost") + ":" +
            System.getenv().getOrDefault("DB_PORT", "5432") + "/" +
            System.getenv().getOrDefault("DB_NAME", "inventory"));

        config.setUsername(
            System.getenv().getOrDefault("DB_USER", "shop"));

        config.setPassword(
            System.getenv().getOrDefault("DB_PASSWORD", "shop"));

        config.setMaximumPoolSize(5);

        ds = new HikariDataSource(config);

        try (Connection con = ds.getConnection();
             Statement st = con.createStatement()) {

            st.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id BIGSERIAL PRIMARY KEY,
                    username VARCHAR(100) UNIQUE NOT NULL,
                    email VARCHAR(150) UNIQUE NOT NULL,
                    password_hash VARCHAR(255) NOT NULL,
                    role VARCHAR(30) NOT NULL,
                    token VARCHAR(100)
                )
            """);

        } catch (Exception e) {
            throw new RuntimeException("Database initialization failed", e);
        }
    }

    public static Connection getConnection() throws Exception {
        return ds.getConnection();
    }
}
