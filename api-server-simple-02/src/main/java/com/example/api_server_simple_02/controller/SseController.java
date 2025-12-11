package com.example.api_server_simple_02.controller;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestTemplate;

@Slf4j
@RestController
@RequestMapping("/sse")
@RequiredArgsConstructor
public class SseController {

    private static final String SERVER01_URL = "http://localhost:8083";
    private final RestTemplate restTemplate;

    /**
     * 메시지를 받아서 api-server-simple-01에 HTTP POST로 전달
     */
    @PostMapping("/test")
    public String sendMessage(@RequestBody String message) {
        log.info("Received message to forward to api-server-simple-01: {}", message);
        
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.TEXT_PLAIN);
        HttpEntity<String> request = new HttpEntity<>(message, headers);
        
        try {
            ResponseEntity<String> response = restTemplate.postForEntity(
                    SERVER01_URL + "/sse/receive", 
                    request, 
                    String.class
            );
            log.info("Message forwarded successfully: {}", response.getBody());
            return "Message forwarded successfully";
        } catch (Exception e) {
            log.error("Error forwarding message", e);
            return "Error forwarding message: " + e.getMessage();
        }
    }
}

