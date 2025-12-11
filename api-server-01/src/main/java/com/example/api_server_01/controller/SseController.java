package com.example.api_server_01.controller;

import com.example.api_server_01.service.SseRelayService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Slf4j
@RestController
@RequestMapping("/sse")
@RequiredArgsConstructor
@CrossOrigin(origins = "*")
public class SseController {

    private final SseRelayService sseRelayService;


    /**
     * 클라이언트별 독립적인 SSE 스트림 엔드포인트
     * 각 연결마다 자동으로 고유 ID를 생성하여 독립적인 스트림 제공
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> streamEvents() {
        // 클라이언트 자동 등록 (고유 ID 자동 생성)
        String clientId = sseRelayService.registerClient(null);
        log.info("New SSE client connected with auto-generated client ID: {}", clientId);
        
        return sseRelayService.getEventStream(clientId)
                .doOnSubscribe(subscription -> 
                    log.info("Client {} subscribed to SSE stream", clientId))
                .doOnCancel(() -> 
                    log.info("Client {} cancelled SSE subscription", clientId));
    }

    /**
     * 현재 등록된 클라이언트 수 조회
     */
    @GetMapping("/clients/count")
    public int getClientCount() {
        return sseRelayService.getClientCount();
    }
}

