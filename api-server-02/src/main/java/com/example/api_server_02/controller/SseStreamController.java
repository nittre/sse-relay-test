package com.example.api_server_02.controller;

import com.example.api_server_02.service.SseServerService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

@Slf4j
@RestController
@RequestMapping("/sse")
@RequiredArgsConstructor
public class SseStreamController {

    private final SseServerService sseServerService;

    /**
     * 구독자별 독립적인 SSE 스트림 엔드포인트
     * @param subscriberId 구독자 ID (쿼리 파라미터, 없으면 자동 생성)
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> streamEvents(
            @RequestParam(required = false) String subscriberId) {
        
        // 구독자 등록 (ID가 없으면 자동 생성)
        String registeredId = sseServerService.registerSubscriber(subscriberId);
        log.info("New SSE client connected with subscriber ID: {}", registeredId);
        
        return sseServerService.getEventStream(registeredId)
                .doOnSubscribe(subscription -> 
                    log.info("Client {} subscribed to SSE stream", registeredId))
                .doOnCancel(() -> 
                    log.info("Client {} cancelled SSE subscription", registeredId));
    }

    /**
     * 현재 등록된 구독자 수 조회
     */
    @GetMapping("/subscribers/count")
    public int getSubscriberCount() {
        return sseServerService.getSubscriberCount();
    }
}

