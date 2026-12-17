package org.straitwatch.auth;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

import javax.security.sasl.AuthenticationException;

import org.apache.hive.service.auth.PasswdAuthenticationProvider;

/**
 * Spark Thrift Server authentication (hive.server2.authentication=CUSTOM, SASL PLAIN).
 *
 * Accounts come from a Docker secret (default /run/secrets/thrift_users, override with THRIFT_USERS_FILE), one line per
 * account: {@code user:sha256hex("straitwatch-thrift|" + user + "|" + password)}. The file is re-read on every login,
 * so a password rotation needs no restart. No password is ever stored or logged in clear.
 */
public class FilePasswdAuthenticationProvider implements PasswdAuthenticationProvider {

    static final String SALT = "straitwatch-thrift|";

    static String digest(String user, String password) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] h = md.digest((SALT + user + "|" + password).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(h);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void Authenticate(String user, String password) throws AuthenticationException {
        if (user == null || password == null || user.isEmpty() || password.isEmpty()) {
            throw new AuthenticationException("missing credentials");
        }
        String env = System.getenv("THRIFT_USERS_FILE");
        Path file = Paths.get(env == null || env.isEmpty() ? "/run/secrets/thrift_users" : env);
        List<String> lines;
        try {
            lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new AuthenticationException("account file unreadable");   // fail closed
        }
        byte[] given = digest(user, password).getBytes(StandardCharsets.US_ASCII);
        for (String line : lines) {
            int i = line.indexOf(':');
            if (i > 0 && line.substring(0, i).equals(user)) {
                byte[] expected = line.substring(i + 1).trim().getBytes(StandardCharsets.US_ASCII);
                if (MessageDigest.isEqual(expected, given)) {   // constant-time comparison
                    return;
                }
                break;
            }
        }
        throw new AuthenticationException("invalid user or password");
    }
}
