package com.sentinel.notification.consumer;

import com.sentinel.notification.model.FraudAlert;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes fraud alerts from the "fraud-alerts" Kafka topic
 * and displays rich, detailed alerts in the console.
 * <p>
 * In a production system, this would integrate with:
 * - Email (SendGrid, SES)
 * - SMS (Twilio)
 * - Slack/Teams webhooks
 * - Push notifications
 * <p>
 * For this project, we output detailed console alerts that make
 * the fraud detection pipeline visible and satisfying to watch.
 */
@Slf4j
@Component
public class AlertConsumer {

    @KafkaListener(
            topics = "${sentinel.kafka.topic.fraud-alerts}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void onFraudAlert(ConsumerRecord<String, FraudAlert> record) {
        var alert = record.value();

        log.warn("""
                
                ╔══════════════════════════════════════════════════════════════════╗
                ║                    🚨 FRAUD ALERT RECEIVED 🚨                   ║
                ╠══════════════════════════════════════════════════════════════════╣
                ║  Alert ID       : {}
                ║  Card ID        : {}
                ║  Transaction ID : {}
                ║  ─────────────────────────────────────────────────────────────  ║
                ║  Previous City  : {}
                ║  Current City   : {}
                ║  Distance       : {} km
                ║  Time Gap       : {} minutes
                ║  Required Speed : {} km/h
                ║  ─────────────────────────────────────────────────────────────  ║
                ║  Risk Level     : {} ⚠️
                ║  Reason         : {}
                ║  Detected At    : {}
                ╚══════════════════════════════════════════════════════════════════╝
                """,
                alert.alertId(),
                alert.cardId(),
                alert.transactionId(),
                alert.previousCity(),
                alert.currentCity(),
                alert.distanceKm(),
                alert.timeGapMinutes(),
                alert.requiredSpeedKmh(),
                alert.riskLevel(),
                alert.reason(),
                alert.detectedAt()
        );
    }
}
