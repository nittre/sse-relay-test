package com.example.api_server_02.controller;

import com.example.api_server_02.service.SseServerService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

@Slf4j
@RestController
@RequestMapping("/sse")
@RequiredArgsConstructor
public class SseController {

    private static final int CHUNK_SIZE = 5; // 청크 크기 (문자 단위)

    private final SseServerService sseServerService;

    /**
     * 메시지를 통으로 전송 (SSE 사용)
     * @param subscriberId 구독자 ID (URL 파라미터)
     * @param message 전송할 메시지
     */
    @PostMapping("/test")
    public Mono<String> sendSseMessage(
            @RequestParam String subscriberId,
            @RequestBody String message) {
        log.info("Received message to forward via SSE (whole) to subscriber {}: {}", subscriberId, message);
        
        // 특정 구독자의 SSE 스트림으로 전송
        sseServerService.sendMessageToSubscriber(subscriberId, message);
        
        return Mono.just("Message sent via SSE to subscriber: " + subscriberId);
    }

    /**
     * 메시지를 청크 단위로 전송 (SSE 스트리밍 사용)
     * @param subscriberId 구독자 ID (URL 파라미터)
     * @param message 전송할 메시지
     */
    @PostMapping("/test/chunk")
    public Mono<String> sendSseMessageChunked(
            @RequestParam String subscriberId,
            @RequestBody String message) {
        log.info("Received message to forward via SSE streaming (chunked) to subscriber {}: {}", subscriberId, message);
        
        // 메시지를 청크로 분할
        List<String> chunks = splitIntoChunks(message, CHUNK_SIZE);
        log.info("Message split into {} chunks for subscriber {}", chunks.size(), subscriberId);
        
        // 청크를 Flux로 변환하고 스트리밍 방식으로 전송 (첫 번째 청크부터 즉시 전송)
        return Flux.fromIterable(chunks)
                .delayElements(Duration.ofMillis(100)) // 청크 간 지연 시간
                .doOnNext(chunk -> {
                    log.info("Streaming chunk via SSE to subscriber {}: {}", subscriberId, chunk);
                    // 각 청크를 특정 구독자의 SSE 스트림으로 전송
                    sseServerService.sendChunkToSubscriber(subscriberId, chunk);
                })
                .then(Mono.just("All chunks sent successfully via SSE streaming to subscriber: " + subscriberId))
                .doOnSuccess(result -> log.info("All chunks forwarded successfully via SSE streaming to subscriber: {}", subscriberId))
                .doOnError(error -> log.error("Error forwarding chunks to subscriber: {}", subscriberId, error));
    }

    private List<String> splitIntoChunks(String message, int chunkSize) {
        List<String> chunks = new ArrayList<>();
        for (int i = 0; i < message.length(); i += chunkSize) {
            int end = Math.min(i + chunkSize, message.length());
            chunks.add(message.substring(i, end));
        }
        return chunks;
    }
}

