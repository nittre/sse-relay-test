package com.example.api_server_01.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

@Slf4j
@Service
@RequiredArgsConstructor
public class SseClientService {

    private static final String SERVER02_URL = "http://localhost:8082";
    private static final String SUBSCRIBER_ID = "api-server-01"; // 구독자 ID
    
    private final WebClient webClient;
    private final SseRelayService sseRelayService;
    private Flux<ServerSentEvent<String>> serverStream;
    private volatile boolean isConnected = false;

    @PostConstruct
    public void connectToServer() {
        log.info("Connecting to api-server-02 SSE stream with subscriber ID: {}", SUBSCRIBER_ID);
        String streamUrl = SERVER02_URL + "/sse/stream?subscriberId=" + SUBSCRIBER_ID;
        serverStream = webClient.get()
                .uri(streamUrl)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .retrieve()
                .bodyToFlux(new ParameterizedTypeReference<ServerSentEvent<String>>() {})
                .doOnSubscribe(subscription -> {
                    log.info("Connected to api-server-02 SSE stream");
                    isConnected = true;
                })
                .doOnNext(event -> {
                    log.info("Received event from api-server-02: type={}, data={}", event.event(), event.data());
                    // 받은 이벤트를 sse-client-fr로 전달
                    sseRelayService.relayFromServer(event);
                })
                .doOnError(error -> {
                    log.error("Error in SSE stream", error);
                    isConnected = false;
                })
                .doOnComplete(() -> {
                    log.info("SSE stream completed");
                    isConnected = false;
                })
                .doOnCancel(() -> {
                    log.info("SSE stream cancelled");
                    isConnected = false;
                })
                .share(); // 여러 구독자가 공유할 수 있도록

        // 스트림 구독 시작 (백그라운드에서 실행)
        serverStream.subscribe();
    }

    @PreDestroy
    public void disconnect() {
        log.info("Disconnecting from api-server-02 SSE stream");
        isConnected = false;
    }

    public boolean isConnected() {
        return isConnected;
    }
}

