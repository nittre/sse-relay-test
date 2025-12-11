package com.example.api_server_simple_01.controller;

import com.example.api_server_simple_01.service.SseService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@Slf4j
@RestController
@RequestMapping("/sse")
@RequiredArgsConstructor
@CrossOrigin(origins = "*")
public class SseController {

    private final SseService sseService;

    /**
     * api-server-simple-02로부터 HTTP POST로 메시지 수신
     */
    @PostMapping("/receive")
    public String receiveMessage(@RequestBody String message) {
        log.info("Received message from api-server-simple-02: {}", message);
        
        // SSE 스트림으로 클라이언트에 전달
        sseService.sendMessage(message);
        
        return "Message received and forwarded via SSE";
    }

    /**
     * sse-client-fr-simple이 연결하는 SSE 엔드포인트
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<SseEmitter> streamEvents() {
        log.info("New SSE client connecting");
        SseEmitter emitter = sseService.createEmitter();
        return ResponseEntity.ok(emitter);
    }
}

