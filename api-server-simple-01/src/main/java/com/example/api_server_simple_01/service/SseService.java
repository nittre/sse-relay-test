package com.example.api_server_simple_01.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.concurrent.CopyOnWriteArrayList;

@Slf4j
@Service
public class SseService {

    // 연결된 모든 클라이언트의 SseEmitter 목록
    private final CopyOnWriteArrayList<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    /**
     * 새로운 SSE 연결 생성
     */
    public SseEmitter createEmitter() {
        SseEmitter emitter = new SseEmitter(Long.MAX_VALUE); // 타임아웃 없음
        
        emitter.onCompletion(() -> {
            log.info("SSE connection completed");
            emitters.remove(emitter);
        });
        
        emitter.onTimeout(() -> {
            log.info("SSE connection timeout");
            emitters.remove(emitter);
        });
        
        emitter.onError((ex) -> {
            log.error("SSE connection error", ex);
            emitters.remove(emitter);
        });
        
        emitters.add(emitter);
        log.info("New SSE client connected. Total clients: {}", emitters.size());
        
        return emitter;
    }

    /**
     * 메시지를 모든 연결된 클라이언트에 전송
     */
    public void sendMessage(String message) {
        log.info("Sending message to {} clients: {}", emitters.size(), message);
        
        emitters.removeIf(emitter -> {
            try {
                emitter.send(SseEmitter.event()
                        .name("message")
                        .data(message));
                return false; // 정상 전송, 유지
            } catch (IOException e) {
                log.error("Error sending message to client", e);
                return true; // 에러 발생, 제거
            }
        });
    }
}

