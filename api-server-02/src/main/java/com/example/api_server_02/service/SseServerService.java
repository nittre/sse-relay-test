package com.example.api_server_02.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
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
public class SseServerService {

    private final ObjectMapper objectMapper = new ObjectMapper();
    
    // 구독자별 독립적인 SSE 스트림 관리 (구독자ID -> Sinks)
    private final Map<String, Sinks.Many<ServerSentEvent<String>>> subscriberSinks = new ConcurrentHashMap<>();

    /**
     * 새로운 구독자 등록 및 독립적인 스트림 생성
     * @param subscriberId 구독자 ID (null이면 자동 생성)
     * @return 구독자 ID
     */
    public String registerSubscriber(String subscriberId) {
        if (subscriberId == null || subscriberId.isEmpty()) {
            subscriberId = UUID.randomUUID().toString();
        }
        
        // 이미 존재하는 구독자인지 확인
        Sinks.Many<ServerSentEvent<String>> existingSink = subscriberSinks.get(subscriberId);
        if (existingSink != null) {
            // 기존 스트림이 종료되었는지 확인
            // unicast Sink는 구독자가 없으면 종료 상태가 될 수 있음
            // 기존 스트림을 정리하고 새로 생성
            log.warn("Subscriber {} already exists, cleaning up old stream and creating new one", subscriberId);
            try {
                existingSink.tryEmitComplete();
            } catch (Exception e) {
                log.debug("Error completing old sink: {}", e.getMessage());
            }
            subscriberSinks.remove(subscriberId);
        }
        
        // 새로운 독립적인 스트림 생성
        Sinks.Many<ServerSentEvent<String>> sink = Sinks.many()
                .unicast()
                .onBackpressureBuffer();
        
        subscriberSinks.put(subscriberId, sink);
        log.info("Registered new subscriber: {}", subscriberId);
        return subscriberId;
    }

    /**
     * 구독자 해제
     */
    public void unregisterSubscriber(String subscriberId) {
        Sinks.Many<ServerSentEvent<String>> sink = subscriberSinks.remove(subscriberId);
        if (sink != null) {
            sink.tryEmitComplete();
            log.info("Unregistered subscriber: {}", subscriberId);
        }
    }

    /**
     * 통채 메시지를 모든 구독자에게 전송
     */
    public void sendMessage(String message) {
        log.info("Sending message via SSE stream to all subscribers: {}", message);
        // JSON 문자열로 감싸서 전송 (Spring이 JSON으로 디코딩 가능하도록)
        String jsonData = toJsonString(message);
        ServerSentEvent<String> event = ServerSentEvent.<String>builder()
                .event("message")
                .data(jsonData)
                .build();
        
        // 모든 구독자에게 전송
        broadcastToAllSubscribers(event);
    }

    /**
     * 청크 메시지를 모든 구독자에게 전송
     */
    public void sendChunk(String chunk) {
        log.info("Sending chunk via SSE stream to all subscribers: {}", chunk);
        // JSON 문자열로 감싸서 전송 (Spring이 JSON으로 디코딩 가능하도록)
        String jsonData = toJsonString(chunk);
        ServerSentEvent<String> event = ServerSentEvent.<String>builder()
                .event("chunk")
                .data(jsonData)
                .build();
        
        // 모든 구독자에게 전송
        broadcastToAllSubscribers(event);
    }

    /**
     * 특정 구독자에게만 메시지 전송
     */
    public void sendMessageToSubscriber(String subscriberId, String message) {
        log.info("Sending message to subscriber {}: {}", subscriberId, message);
        String jsonData = toJsonString(message);
        ServerSentEvent<String> event = ServerSentEvent.<String>builder()
                .event("message")
                .data(jsonData)
                .build();
        
        sendToSubscriber(subscriberId, event);
    }

    /**
     * 특정 구독자에게만 청크 전송
     */
    public void sendChunkToSubscriber(String subscriberId, String chunk) {
        log.info("Sending chunk to subscriber {}: {}", subscriberId, chunk);
        String jsonData = toJsonString(chunk);
        ServerSentEvent<String> event = ServerSentEvent.<String>builder()
                .event("chunk")
                .data(jsonData)
                .build();
        
        sendToSubscriber(subscriberId, event);
    }

    /**
     * 모든 구독자에게 브로드캐스트
     */
    private void broadcastToAllSubscribers(ServerSentEvent<String> event) {
        subscriberSinks.forEach((subscriberId, sink) -> {
            Sinks.EmitResult result = sink.tryEmitNext(event);
            if (result.isFailure()) {
                log.warn("Failed to send event to subscriber {}: {}", subscriberId, result);
                // 실패한 구독자는 제거
                if (result == Sinks.EmitResult.FAIL_TERMINATED || result == Sinks.EmitResult.FAIL_OVERFLOW) {
                    subscriberSinks.remove(subscriberId);
                }
            }
        });
    }

    /**
     * 특정 구독자에게 전송
     */
    private void sendToSubscriber(String subscriberId, ServerSentEvent<String> event) {
        Sinks.Many<ServerSentEvent<String>> sink = subscriberSinks.get(subscriberId);
        if (sink != null) {
            Sinks.EmitResult result = sink.tryEmitNext(event);
            if (result.isFailure()) {
                log.warn("Failed to send event to subscriber {}: {}", subscriberId, result);
            }
        } else {
            log.warn("Subscriber {} not found", subscriberId);
        }
    }

    /**
     * 문자열을 JSON 문자열로 변환 (이스케이프 처리 포함)
     */
    private String toJsonString(String text) {
        try {
            return objectMapper.writeValueAsString(text);
        } catch (JsonProcessingException e) {
            log.error("Error converting string to JSON", e);
            // 실패 시 간단한 이스케이프 처리
            return "\"" + text.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "\\r") + "\"";
        }
    }

    /**
     * 구독자의 독립적인 SSE 스트림 제공
     * @param subscriberId 구독자 ID
     * @return 해당 구독자의 독립적인 스트림
     */
    public Flux<ServerSentEvent<String>> getEventStream(String subscriberId) {
        Sinks.Many<ServerSentEvent<String>> sink = subscriberSinks.get(subscriberId);
        if (sink == null) {
            log.warn("Subscriber {} not found, creating new stream", subscriberId);
            registerSubscriber(subscriberId);
            sink = subscriberSinks.get(subscriberId);
        }
        
        return sink.asFlux()
                .doOnCancel(() -> {
                    log.info("SSE connection cancelled for subscriber: {}", subscriberId);
                    unregisterSubscriber(subscriberId);
                })
                .doOnComplete(() -> {
                    log.info("SSE stream completed for subscriber: {}", subscriberId);
                    unregisterSubscriber(subscriberId);
                })
                .doOnError(error -> {
                    log.error("SSE stream error for subscriber: {}", subscriberId, error);
                    unregisterSubscriber(subscriberId);
                });
    }

    /**
     * 현재 등록된 구독자 수 반환
     */
    public int getSubscriberCount() {
        return subscriberSinks.size();
    }
}

