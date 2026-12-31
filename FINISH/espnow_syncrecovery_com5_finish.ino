
#include <WiFi.h>
#include <esp_now.h>
#include <esp_wifi.h>
#include <esp_timer.h>
#include <esp_system.h>
#include <freertos/FreeRTOS.h>
#include <freertos/queue.h>

// ========================================
// 1. 보드 설정
// ========================================

// COM6 출발: true
// COM5 도착: false
const bool IS_START = false;
const bool TEST_DROP_ACK = false;

uint8_t startMAC[] = {
  0xF4, 0x12, 0xFA, 0x43, 0xE5, 0x44
};

uint8_t finishMAC[] = {
  0xF4, 0x12, 0xFA, 0x43, 0xE2, 0x54
};

uint8_t* peerMAC = IS_START ? finishMAC : startMAC;

// ========================================
// 2. 패킷 구조
// ========================================

const uint32_t DATA = 1;
const uint32_t ACK = 2;

struct Packet {
  uint32_t type;
  uint32_t seq;

  int64_t t1;
  int64_t t2;
  int64_t t3;

  int64_t syncOffset;
  uint32_t syncValid;

  // 추가: 재부팅 감지
  uint32_t sessionID;
  uint32_t targetSessionID;
};

struct Received {
  Packet packet;
  int64_t rxTime;
};

QueueHandle_t rxQueue;

// ========================================
// 3. 통신 상태 변수
// ========================================

uint32_t seq = 0;
uint32_t total = 0;
uint32_t success = 0;
uint32_t fail = 0;

uint32_t firstSuccess = 0;
uint32_t recovered = 0;
uint32_t totalRetries = 0;

uint32_t retryCount = 0;
const uint32_t MAX_RETRY = 3;

bool waitingACK = false;

uint32_t lastRxSeq = 0;
uint32_t duplicateCount = 0;
bool hasLastRx = false;

int64_t txTime = 0;
int64_t lastSend = 0;

const int64_t INTERVAL_US = 1000000;
const int64_t TIMEOUT_US = 200000;

// ========================================
// 4. Session ID 및 연결 상태
// ========================================

uint32_t mySessionID = 0;
uint32_t peerSessionID = 0;

bool hasPeerSession = false;
bool linkAlive = false;

int64_t lastPeerTime = 0;

const int64_t LINK_TIMEOUT_US = 10000000;

// ========================================
// 5. 시간 동기화 설정
// ========================================

const int64_t MAX_DELAY_US = 3800;

// 기존 10초 -> 30초
const int64_t SYNC_TIMEOUT_US = 30000000;

// OFFSET 이상치 허용 범위: 1ms
const int64_t MAX_OFFSET_DIFF_US = 1000;

const uint32_t SYNC_SAMPLES = 10;

int64_t offsetBuffer[SYNC_SAMPLES] = {};

uint32_t sampleIndex = 0;
uint32_t sampleCount = 0;

uint32_t acceptedCount = 0;
uint32_t rejectedCount = 0;
uint32_t offsetRejectedCount = 0;

int64_t filteredOffset = 0;
int64_t lastSyncTime = 0;

bool syncReady = false;

// ========================================
// 6. 동기화 초기화
// ========================================

void resetSync() {

  syncReady = false;

  sampleCount = 0;
  sampleIndex = 0;

  filteredOffset = 0;
  lastSyncTime = 0;

  memset(offsetBuffer, 0, sizeof(offsetBuffer));

  Serial.println("SYNC RESET");
}

// ========================================
// 7. 상대 보드 Session 확인
// ========================================

void checkPeerSession(uint32_t incomingSession) {

  if (!hasPeerSession) {

    peerSessionID = incomingSession;
    hasPeerSession = true;

    Serial.printf(
      "PEER SESSION: %08lX\n",
      (unsigned long)peerSessionID
    );

    return;
  }

  if (peerSessionID != incomingSession) {

    Serial.printf(
      "PEER REBOOT: %08lX -> %08lX\n",
      (unsigned long)peerSessionID,
      (unsigned long)incomingSession
    );

    peerSessionID = incomingSession;

    hasLastRx = false;
    lastRxSeq = 0;

    resetSync();
  }
}

// ========================================
// 8. 연결 상태 갱신
// ========================================

void updateLink(int64_t rxTime) {

  lastPeerTime = rxTime;

  if (!linkAlive) {

    linkAlive = true;
    Serial.println("LINK READY");
  }
}

// ========================================
// 9. ESP-NOW 수신 콜백
// ========================================

void onReceive(
  const esp_now_recv_info_t* info,
  const uint8_t* data,
  int len
) {

  if (len != sizeof(Packet)) return;

  if (memcmp(info->src_addr, peerMAC, 6) != 0) {
    return;
  }

  Received received;

  received.rxTime = esp_timer_get_time();

  memcpy(
    &received.packet,
    data,
    sizeof(Packet)
  );

  xQueueSend(rxQueue, &received, 0);
}

// ========================================
// 10. 시간 동기화 필터
// ========================================

void updateSync(
  int64_t offset,
  int64_t netDelay
) {

  // 지연시간 검사
  if (netDelay < 0 || netDelay > MAX_DELAY_US) {

    rejectedCount++;

    Serial.printf(
      "SYNC REJECT | DELAY: %.3f ms\n",
      netDelay / 1000.0
    );

    return;
  }

  // 추가: OFFSET 일관성 검사
  if (sampleCount > 0) {

    int64_t difference = offset - filteredOffset;

    if (difference < 0) {
      difference = -difference;
    }

    if (difference > MAX_OFFSET_DIFF_US) {

      rejectedCount++;
      offsetRejectedCount++;

      Serial.printf(
        "OFFSET REJECT | DIFF: %.3f ms\n",
        difference / 1000.0
      );

      // 초기 샘플이 잘못됐을 가능성에 대비
      if (!syncReady) {
        resetSync();
      }

      return;
    }
  }

  acceptedCount++;

  offsetBuffer[sampleIndex] = offset;

  sampleIndex =
    (sampleIndex + 1) % SYNC_SAMPLES;

  if (sampleCount < SYNC_SAMPLES) {
    sampleCount++;
  }

  int64_t sum = 0;

  for (uint32_t i = 0; i < sampleCount; i++) {
    sum += offsetBuffer[i];
  }

  filteredOffset = sum / sampleCount;

  lastSyncTime = esp_timer_get_time();

  if (sampleCount >= SYNC_SAMPLES) {
    syncReady = true;
  }

  Serial.printf(
    "SYNC ACCEPT | SAMPLES: %lu/%lu\n",
    (unsigned long)sampleCount,
    (unsigned long)SYNC_SAMPLES
  );

  Serial.printf(
    "FILTERED OFFSET: %.3f ms | %s\n",
    filteredOffset / 1000.0,
    syncReady ? "SYNC READY" : "SYNC WAIT"
  );
}

// ========================================
// 11. 통신 및 동기화 타임아웃
// ========================================

void checkSyncTimeout() {

  int64_t now = esp_timer_get_time();

  // 실제 통신 두절: 10초
  if (
    linkAlive &&
    now - lastPeerTime >= LINK_TIMEOUT_US
  ) {

    linkAlive = false;

    Serial.println("LINK LOST");

    if (syncReady || sampleCount > 0) {
      Serial.println("SYNC LOST");
    }

    resetSync();
  }

  // 유효한 동기화 샘플 부족: 30초
  if (
    (syncReady || sampleCount > 0) &&
    now - lastSyncTime >= SYNC_TIMEOUT_US
  ) {

    Serial.println("SYNC LOST | SAMPLE TIMEOUT");

    resetSync();
  }
}

// ========================================
// 12. 통계 출력
// ========================================

void printStats() {

  float rate =
    total > 0
    ? 100.0f * success / total
    : 0.0f;

  Serial.printf(
    "TOTAL: %lu | OK: %lu | FAIL: %lu | RATE: %.2f%%\n",
    (unsigned long)total,
    (unsigned long)success,
    (unsigned long)fail,
    rate
  );

  Serial.printf(
    "FIRST OK: %lu | RECOVERED: %lu | RETRIES: %lu\n",
    (unsigned long)firstSuccess,
    (unsigned long)recovered,
    (unsigned long)totalRetries
  );

  Serial.printf(
    "SYNC ACCEPTED: %lu | REJECTED: %lu\n",
    (unsigned long)acceptedCount,
    (unsigned long)rejectedCount
  );

  Serial.printf(
    "OFFSET REJECTED: %lu\n",
    (unsigned long)offsetRejectedCount
  );
}

// ========================================
// 13. DATA 전송
// ========================================

void sendData() {

  Packet packet = {};

  packet.type = DATA;
  packet.seq = seq;

  packet.sessionID = mySessionID;

  packet.targetSessionID =
    hasPeerSession ? peerSessionID : 0;

  packet.syncOffset = filteredOffset;

  packet.syncValid =
    (syncReady && linkAlive) ? 1 : 0;

  txTime = esp_timer_get_time();

  packet.t1 = txTime;

  waitingACK = true;

  esp_err_t result = esp_now_send(
    peerMAC,
    (uint8_t*)&packet,
    sizeof(packet)
  );

  Serial.printf(
    "TX DATA: %lu | ATTEMPT: %lu | %s\n",
    (unsigned long)seq,
    (unsigned long)(retryCount + 1),
    result == ESP_OK ? "QUEUED" : "ERROR"
  );
}

// ========================================
// 14. 초기 설정
// ========================================

void setup() {

  Serial.begin(115200);
  delay(1000);

  WiFi.mode(WIFI_STA);

  // 부팅할 때 새로운 Session ID 생성
  do {
    mySessionID = esp_random();
  } while (mySessionID == 0);

  if (
    esp_wifi_set_channel(
      6,
      WIFI_SECOND_CHAN_NONE
    ) != ESP_OK
  ) {

    Serial.println("CHANNEL FAIL");

    while (true) delay(1000);
  }

  if (esp_now_init() != ESP_OK) {

    Serial.println("INIT FAIL");

    while (true) delay(1000);
  }

  rxQueue = xQueueCreate(
    16,
    sizeof(Received)
  );

  if (rxQueue == NULL) {

    Serial.println("QUEUE FAIL");

    while (true) delay(1000);
  }

  esp_now_peer_info_t peerInfo = {};

  memcpy(peerInfo.peer_addr, peerMAC, 6);

  peerInfo.channel = 6;
  peerInfo.ifidx = WIFI_IF_STA;
  peerInfo.encrypt = false;

  if (esp_now_add_peer(&peerInfo) != ESP_OK) {

    Serial.println("PEER ADD FAIL");

    while (true) delay(1000);
  }

  if (
    esp_now_register_recv_cb(onReceive)
    != ESP_OK
  ) {

    Serial.println("CALLBACK FAIL");

    while (true) delay(1000);
  }

  Serial.println(
    IS_START ? "START READY" : "FINISH READY"
  );

  Serial.printf(
    "MY SESSION: %08lX\n",
    (unsigned long)mySessionID
  );

  Serial.printf(
    "PACKET SIZE: %u Bytes\n",
    (unsigned int)sizeof(Packet)
  );

  Serial.println("SYNC WAIT");
}

// ========================================
// 15. 메인 루프
// ========================================

void loop() {

  checkSyncTimeout();

  Received received;

  while (
    xQueueReceive(rxQueue, &received, 0)
    == pdTRUE
  ) {

    Packet packet = received.packet;

    // ------------------------------------
    // 도착 보드: DATA 수신
    // ------------------------------------

    if (!IS_START && packet.type == DATA) {

      if (packet.sessionID == 0) {
        continue;
      }

      checkPeerSession(packet.sessionID);

      updateLink(received.rxTime);

      bool duplicate =
        hasLastRx &&
        packet.seq == lastRxSeq;

      if (duplicate) {

        duplicateCount++;

        Serial.printf(
          "DUPLICATE: %lu | COUNT: %lu\n",
          (unsigned long)packet.seq,
          (unsigned long)duplicateCount
        );

      } else {

        lastRxSeq = packet.seq;
        hasLastRx = true;

        Serial.printf(
          "NEW DATA: %lu\n",
          (unsigned long)packet.seq
        );
      }

      if (
        TEST_DROP_ACK &&
        !duplicate &&
        packet.seq % 10 == 0
      ) {

        Serial.println("TEST: ACK DROPPED");

        continue;
      }

      // ACK 패킷 구성

      Packet reply = {};

      reply.type = ACK;
      reply.seq = packet.seq;

      reply.sessionID = mySessionID;
      reply.targetSessionID = packet.sessionID;

      reply.t1 = packet.t1;
      reply.t2 = received.rxTime;
      reply.t3 = esp_timer_get_time();

      esp_err_t result = esp_now_send(
        peerMAC,
        (uint8_t*)&reply,
        sizeof(reply)
      );

      Serial.printf(
        "TX ACK: %lu | %s\n",
        (unsigned long)reply.seq,
        result == ESP_OK ? "QUEUED" : "ERROR"
      );

      // 현재 부팅 세션에 해당하는
      // OFFSET만 사용

      if (
        packet.syncValid == 1 &&
        packet.targetSessionID == mySessionID
      ) {

        filteredOffset = packet.syncOffset;

        lastSyncTime = received.rxTime;

        syncReady = true;

        Serial.printf(
          "SYNC OFFSET: %.3f ms | SYNC READY\n",
          filteredOffset / 1000.0
        );

      } else {

        syncReady = false;
        filteredOffset = 0;

        Serial.println("SYNC WAIT");
      }
    }

    // ------------------------------------
    // 출발 보드: ACK 수신
    // ------------------------------------

    if (IS_START && packet.type == ACK) {

      if (
        waitingACK &&
        packet.seq == seq &&
        packet.t1 == txTime &&
        packet.targetSessionID == mySessionID &&
        packet.sessionID != 0
      ) {

        int64_t rtt =
          received.rxTime - txTime;

        if (rtt >= 0 && rtt <= TIMEOUT_US) {

          checkPeerSession(packet.sessionID);

          updateLink(received.rxTime);

          waitingACK = false;
          success++;

          if (retryCount == 0) {

            firstSuccess++;

            int64_t t1 = packet.t1;
            int64_t t2 = packet.t2;
            int64_t t3 = packet.t3;
            int64_t t4 = received.rxTime;

            int64_t offset =
              ((t2 - t1) + (t3 - t4)) / 2;

            int64_t netDelay =
              (t4 - t1) - (t3 - t2);

            Serial.printf(
              "OFFSET: %.3f ms | DELAY: %.3f ms\n",
              offset / 1000.0,
              netDelay / 1000.0
            );

            if (t3 >= t2) {
              updateSync(offset, netDelay);
            }

            Serial.printf(
              "ACK OK: %lu | RTT: %.3f ms\n",
              (unsigned long)seq,
              rtt / 1000.0
            );

          } else {

            recovered++;

            Serial.printf(
              "RECOVERED: %lu | RETRY: %lu\n",
              (unsigned long)seq,
              (unsigned long)retryCount
            );
          }

          printStats();
        }
      }
    }
  }

  // --------------------------------------
  // 출발 보드: 재전송 및 신규 전송
  // --------------------------------------

  if (IS_START) {

    int64_t now = esp_timer_get_time();

    if (
      waitingACK &&
      now - txTime >= TIMEOUT_US
    ) {

      if (retryCount < MAX_RETRY) {

        retryCount++;
        totalRetries++;

        Serial.printf(
          "RETRY: %lu | SEQ: %lu\n",
          (unsigned long)retryCount,
          (unsigned long)seq
        );

        sendData();

      } else {

        waitingACK = false;
        fail++;

        Serial.printf(
          "FINAL FAIL: %lu\n",
          (unsigned long)seq
        );

        printStats();
      }
    }

    if (
      !waitingACK &&
      now - lastSend >= INTERVAL_US
    ) {

      lastSend = now;

      seq++;
      total++;

      retryCount = 0;

      sendData();
    }
  }

  delay(1);
}
