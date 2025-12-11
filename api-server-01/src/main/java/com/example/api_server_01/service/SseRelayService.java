package com.example.api_server_01.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
@RequiredArgsConstructor
public class SseRelayService {

    // 구독자별 독립적인 SSE 스트림 관리 (구독자ID -> Sinks)
    private final Map<String, Sinks.Many<ServerSentEvent<String>>> clientSinks = new ConcurrentHashMap<>();

    /**
     * 새로운 구독자 등록 및 독립적인 스트림 생성
     * @param clientId 클라이언트 ID (null이면 자동 생성)
     * @return 클라이언트 ID
     */
    public String registerClient(String clientId) {
        if (clientId == null || clientId.isEmpty()) {
            clientId = UUID.randomUUID().toString();
        }
        
        // 이미 존재하는 클라이언트인지 확인
        if (clientSinks.containsKey(clientId)) {
            log.warn("Client {} already exists, reusing existing stream", clientId);
            return clientId;
        }
        
        // 새로운 독립적인 스트림 생성
        Sinks.Many<ServerSentEvent<String>> sink = Sinks.many()
                .unicast()
                .onBackpressureBuffer();
        
        clientSinks.put(clientId, sink);
        log.info("Registered new client: {}", clientId);
        return clientId;
    }

    /**
     * 구독자 해제
     */
    public void unregisterClient(String clientId) {
        Sinks.Many<ServerSentEvent<String>> sink = clientSinks.remove(clientId);
        if (sink != null) {
            sink.tryEmitComplete();
            log.info("Unregistered client: {}", clientId);
        }
    }

    /**
     * api-server-02로부터 받은 SSE 이벤트를 모든 클라이언트에 전달
     */
    public void relayFromServer(ServerSentEvent<String> event) {
        log.info("Relaying event from api-server-02 to all clients: type={}, data={}", event.event(), event.data());
        // 모든 클라이언트에게 브로드캐스트
        broadcastToAllClients(event);
    }

    /**
     * 특정 클라이언트에게만 이벤트 전달
     */
    public void relayToClient(String clientId, ServerSentEvent<String> event) {
        log.info("Relaying event to client {}: type={}, data={}", clientId, event.event(), event.data());
        sendToClient(clientId, event);
    }

    /**
     * 모든 클라이언트에게 브로드캐스트
     */
    private void broadcastToAllClients(ServerSentEvent<String> event) {
        clientSinks.forEach((clientId, sink) -> {
            Sinks.EmitResult result = sink.tryEmitNext(event);
            if (result.isFailure()) {
                log.warn("Failed to send event to client {}: {}", clientId, result);
                // 실패한 클라이언트는 제거
                if (result == Sinks.EmitResult.FAIL_TERMINATED || result == Sinks.EmitResult.FAIL_OVERFLOW) {
                    clientSinks.remove(clientId);
                }
            }
        });
    }

    /**
     * 특정 클라이언트에게 전송
     */
    private void sendToClient(String clientId, ServerSentEvent<String> event) {
        Sinks.Many<ServerSentEvent<String>> sink = clientSinks.get(clientId);
        if (sink != null) {
            Sinks.EmitResult result = sink.tryEmitNext(event);
            if (result.isFailure()) {
                log.warn("Failed to send event to client {}: {}", clientId, result);
            }
        } else {
            log.warn("Client {} not found", clientId);
        }
    }

    /**
     * 클라이언트의 독립적인 SSE 스트림 제공
     * @param clientId 클라이언트 ID
     * @return 해당 클라이언트의 독립적인 스트림
     */
    public Flux<ServerSentEvent<String>> getEventStream(String clientId) {
        Sinks.Many<ServerSentEvent<String>> sink = clientSinks.get(clientId);
        if (sink == null) {
            log.warn("Client {} not found, creating new stream", clientId);
            registerClient(clientId);
            sink = clientSinks.get(clientId);
        }
        
        return sink.asFlux()
                .doOnCancel(() -> {
                    log.info("Client SSE connection cancelled: {}", clientId);
                    unregisterClient(clientId);
                })
                .doOnComplete(() -> {
                    log.info("Client SSE stream completed: {}", clientId);
                    unregisterClient(clientId);
                })
                .doOnError(error -> {
                    log.error("Client SSE stream error: {}", clientId, error);
                    unregisterClient(clientId);
                });
    }

    /**
     * 현재 등록된 클라이언트 수 반환
     */
    public int getClientCount() {
        return clientSinks.size();
    }
}

