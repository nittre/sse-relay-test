import { useState, useEffect, useRef } from "react";
import "./App.css";

function App() {
  const [messages, setMessages] = useState<string[]>([]);
  const [currentChunkMessage, setCurrentChunkMessage] = useState<string>("");
  const [isConnected, setIsConnected] = useState(false);
  const eventSourceRef = useRef<EventSource | null>(null);

  useEffect(() => {
    // SSE 연결 시작
    const eventSource = new EventSource("http://localhost:8081/sse/stream");
    eventSourceRef.current = eventSource;

    eventSource.onopen = () => {
      console.log("SSE 연결 성공");
      setIsConnected(true);
    };

    // 통채 메시지 처리
    eventSource.addEventListener("message", (event) => {
      console.log("통채 메시지 수신:", event.data);
      setMessages((prev) => [...prev, event.data]);
    });

    // 청크 메시지 처리
    eventSource.addEventListener("chunk", (event) => {
      console.log("청크 수신:", event.data);
      setCurrentChunkMessage((prev) => prev + event.data);
    });

    eventSource.onerror = (error) => {
      console.error("SSE 연결 오류:", error);
      setIsConnected(false);
    };

    // 컴포넌트 언마운트 시 연결 종료
    return () => {
      eventSource.close();
      eventSourceRef.current = null;
    };
  }, []);

  const clearMessages = () => {
    setMessages([]);
    setCurrentChunkMessage("");
  };

  return (
    <div className="app-container">
      <h1>SSE Client (Frontend)</h1>

      <div className="status-container">
        <div
          className={`status-indicator ${
            isConnected ? "connected" : "disconnected"
          }`}
        >
          {isConnected ? "🟢 연결됨" : "🔴 연결 끊김"}
      </div>
        <button onClick={clearMessages} className="clear-button">
          메시지 지우기
        </button>
      </div>

      <div className="messages-container">
        <h2>수신된 메시지:</h2>
        {messages.length === 0 && !currentChunkMessage ? (
          <p className="no-messages">아직 메시지가 없습니다...</p>
        ) : (
          <ul className="messages-list">
            {messages.map((message, index) => (
              <li key={index} className="message-item message-complete">
                {message}
              </li>
            ))}
            {currentChunkMessage && (
              <li className="message-item message-chunk">
                {currentChunkMessage}
              </li>
            )}
          </ul>
        )}
      </div>
    </div>
  );
}

export default App;
