package pt.ulusofona.cd.notification.events;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import pt.ulusofona.cd.notification.dto.ReservationEventMessage;
import pt.ulusofona.cd.notification.dto.RestaurantNotifiedEvent;
import pt.ulusofona.cd.notification.dto.NotificationPayload;
import pt.ulusofona.cd.notification.service.IdempotencyService;
import pt.ulusofona.cd.notification.service.NotificationService;

@Service
public class ReservationConfirmedConsumer {

    private final NotificationService notificationService;
    private final RestaurantNotifiedProducer producer;
    private final IdempotencyService idempotency;

    public ReservationConfirmedConsumer(NotificationService notificationService,
                                        RestaurantNotifiedProducer producer,
                                        IdempotencyService idempotency) {
        this.notificationService = notificationService;
        this.producer = producer;
        this.idempotency = idempotency;
    }

    @KafkaListener(
            topics = "reservation-confirmed-events",
            groupId = "notification-service-group"
    )
    public void consume(ReservationEventMessage event) {

        if (idempotency.alreadyProcessed(event.traceId, event.eventType)) {
            return;
        }

        var notification = notificationService.notifyRestaurant(event);

        producer.publish(new RestaurantNotifiedEvent(
                notification.status,
                event.traceId,
                new NotificationPayload(notification.id, event.payload.reservationId, notification.recipient)
        ));

        idempotency.markProcessed(event.traceId, event.eventType);
    }
}
