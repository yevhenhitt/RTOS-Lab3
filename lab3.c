
#include <stdio.h>
#include <stdint.h>

#include "FreeRTOS.h"
#include "task.h"
#include "queue.h"

#define VARIANT 5
#define EXPERIMENT 1

#define SEND_TIMEOUT_MS 50
#define RECEIVE_TIMEOUT_MS 300

#define CONSUMER_DELAY_MS 150
#define MONITOR_DELAY_MS 500

#define PRODUCER_FAST_MS 50
#define PRODUCER_SLOW_MS 600

#define PHASE_DURATION_MS 8000

#if EXPERIMENT == 1
#define QUEUE_LEN 10
#define PRODUCER_PRIORITY 2
#define CONSUMER_PRIORITY 1
#elif EXPERIMENT == 2
#define QUEUE_LEN 10
#define PRODUCER_PRIORITY 1
#define CONSUMER_PRIORITY 2
#elif EXPERIMENT == 3
#define QUEUE_LEN 1
#define PRODUCER_PRIORITY 2
#define CONSUMER_PRIORITY 1
#elif EXPERIMENT == 4
#define QUEUE_LEN 1
#define PRODUCER_PRIORITY 1
#define CONSUMER_PRIORITY 2
#else
#error Invalid experiment number
#endif

#define MONITOR_PRIORITY 1

typedef struct
{
    float temp;
    char id;
} SensorData;

static QueueHandle_t qData = NULL;

/* Producer task. */
static void vProducer(void* arg)
{
    (void)arg;

    SensorData data;
    uint32_t sequence = 0;

    TickType_t phaseStart = xTaskGetTickCount();

    BaseType_t fastMode = pdTRUE;

    for (;;)
    {
        TickType_t now = xTaskGetTickCount();

        if (now - phaseStart >=
            pdMS_TO_TICKS(PHASE_DURATION_MS))
        {
            fastMode = !fastMode;
            phaseStart = now;

            taskENTER_CRITICAL();

            printf("\n[Producer] Mode: %s\n\n",
                fastMode ? "FAST" : "SLOW");

            taskEXIT_CRITICAL();
        }

        /* Generate sensor data. */
        data.temp = 20.0f +
            (float)(sequence % 100) * 0.1f;

        data.id = (char)('A' + sequence % 26);

        sequence++;

        /* Send data to the queue. */
        BaseType_t result = xQueueSend(
            qData,
            &data,
            pdMS_TO_TICKS(SEND_TIMEOUT_MS)
        );

        taskENTER_CRITICAL();

        if (result == pdPASS)
        {
            printf(
                "[Producer] sent ID:%c Temp:%.1f "
                "(tick %llu)\n",
                data.id,
                data.temp,
                (unsigned long long)xTaskGetTickCount()
            );
        }
        else
        {
            printf(
                "[Producer] queue full! ID:%c "
                "(tick %llu)\n",
                data.id,
                (unsigned long long)xTaskGetTickCount()
            );
        }

        taskEXIT_CRITICAL();

        vTaskDelay(pdMS_TO_TICKS(
            fastMode ? PRODUCER_FAST_MS
            : PRODUCER_SLOW_MS
        ));
    }
}

/* Consumer task. */
static void vConsumer(void* arg)
{
    (void)arg;

    SensorData data;

    for (;;)
    {
        BaseType_t result = xQueueReceive(
            qData,
            &data,
            pdMS_TO_TICKS(RECEIVE_TIMEOUT_MS)
        );

        taskENTER_CRITICAL();

        if (result == pdPASS)
        {
            printf(
                "[Consumer] got ID:%c Temp:%.1f "
                "(tick %llu)\n",
                data.id,
                data.temp,
                (unsigned long long)xTaskGetTickCount()
            );
        }
        else
        {
            printf(
                "[Consumer] timeout waiting for data "
                "(tick %llu)\n",
                (unsigned long long)xTaskGetTickCount()
            );
        }

        taskEXIT_CRITICAL();

        vTaskDelay(
            pdMS_TO_TICKS(CONSUMER_DELAY_MS)
        );
    }
}

/* Queue monitoring task. */
static void vMonitor(void* arg)
{
    (void)arg;

    for (;;)
    {
        taskENTER_CRITICAL();

        UBaseType_t freeSlots =
            uxQueueSpacesAvailable(qData);

        UBaseType_t usedSlots =
            QUEUE_LEN - freeSlots;

        printf(
            "[Monitor] Free slots: %u/%u | "
            "Used slots: %u | Tick:%llu\n",
            (unsigned int)freeSlots,
            (unsigned int)QUEUE_LEN,
            (unsigned int)usedSlots,
            (unsigned long long)xTaskGetTickCount()
        );

        taskEXIT_CRITICAL();

        vTaskDelay(
            pdMS_TO_TICKS(MONITOR_DELAY_MS)
        );
    }
}

/* Create the queue and tasks. */
void lab3_start(void)
{
    printf("RTOS Laboratory Work 3\n");
    printf("Variant: %d\n", VARIANT);
    printf("Experiment: %d\n", EXPERIMENT);
    printf("Queue length: %d\n", QUEUE_LEN);
    printf("Producer priority: %d\n", PRODUCER_PRIORITY);
    printf("Consumer priority: %d\n", CONSUMER_PRIORITY);
    printf("Monitor priority: %d\n", MONITOR_PRIORITY);
    printf("Send timeout: %d ms\n", SEND_TIMEOUT_MS);
    printf("Receive timeout: %d ms\n", RECEIVE_TIMEOUT_MS);
    printf("Producer mode: FAST\n\n");

    qData = xQueueCreate(
        QUEUE_LEN,
        sizeof(SensorData)
    );

    configASSERT(qData != NULL);

    BaseType_t result;

    result = xTaskCreate(
        vProducer,
        "Producer",
        1024,
        NULL,
        PRODUCER_PRIORITY,
        NULL
    );

    configASSERT(result == pdPASS);

    result = xTaskCreate(
        vConsumer,
        "Consumer",
        1024,
        NULL,
        CONSUMER_PRIORITY,
        NULL
    );

    configASSERT(result == pdPASS);

    result = xTaskCreate(
        vMonitor,
        "Monitor",
        1024,
        NULL,
        MONITOR_PRIORITY,
        NULL
    );

    configASSERT(result == pdPASS);

    vTaskStartScheduler();
}
