package com.example.messaging.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.simp.stomp.StompCommand;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.messaging.support.ChannelInterceptor;
import org.springframework.messaging.support.MessageHeaderAccessor;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Authenticates STOMP CONNECT frames using a bearer token from the "Authorization"
 * header. Swap the token validation for your real JWT verifier.
 */
@Slf4j
@Component
public class StompAuthChannelInterceptor implements ChannelInterceptor {

    @Override
    public Message<?> preSend(Message<?> message, MessageChannel channel) {
        StompHeaderAccessor acc = MessageHeaderAccessor.getAccessor(message, StompHeaderAccessor.class);
        if (acc == null || !StompCommand.CONNECT.equals(acc.getCommand())) return message;

        String auth = acc.getFirstNativeHeader("Authorization");
        String userId = resolveUserFromToken(auth);
        if (userId == null) {
            log.warn("Rejecting STOMP CONNECT with missing/invalid Authorization header");
            throw new IllegalArgumentException("Unauthorized WebSocket connect");
        }
        var principal = new UsernamePasswordAuthenticationToken(userId, null, List.of());
        acc.setUser(principal);
        return message;
    }

    // TODO: replace with real JWT / session validation.
    private String resolveUserFromToken(String auth) {
        if (auth == null || !auth.startsWith("Bearer ")) return null;
        String token = auth.substring("Bearer ".length()).trim();
        return token.isEmpty() ? null : token;
    }
}
