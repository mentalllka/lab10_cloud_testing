"""Запуск системы целиком и демонстрация мониторинга."""
from threading import Event, Thread
import time
from uuid import uuid4
from start_localstack import start_localstack
from cloud_pipeline import CloudDataPipeline
from cloud_monitor import CloudMonitor


def run_cloud_system():
    print('ЗАПУСК СИСТЕМЫ ТЕСТИРОВАНИЯ ОБЛАЧНЫХ СЕРВИСОВ')
    if not start_localstack():
        raise RuntimeError('Не удалось запустить LocalStack')
    pipeline = CloudDataPipeline()
    monitor = CloudMonitor()
    queue = monitor.client.create_queue('monitoring-queue-' + uuid4().hex[:8])
    if not queue:
        raise RuntimeError('Не создана очередь мониторинга')
    # Старые файлы не считаем новыми при запуске всей системы.
    monitor.last_files = set(monitor.client.list_bucket_files(pipeline.raw_bucket, strict=True))
    stop = Event()
    threads = [Thread(target=monitor.monitor_s3_bucket, args=(pipeline.raw_bucket, 1, stop, queue)),
               Thread(target=monitor.monitor_sqs_queue, args=(queue, 1, stop))]
    for thread in threads:
        thread.start()
    try:
        pipeline.run_full_pipeline()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if monitor.metrics['sqs_messages_received'] >= 1:
                break
            time.sleep(0.2)
    finally:
        stop.set()
        for thread in threads:
            thread.join()
        monitor.print_metrics()
        monitor.client.sqs_client.delete_queue(QueueUrl=queue)
    if monitor.metrics['errors'] or not monitor.metrics['sqs_messages_received']:
        raise RuntimeError('Мониторинг не подтвердил получение уведомления')
    print('СИСТЕМА УСПЕШНО ЗАВЕРШИЛА РАБОТУ')
    print('Для остановки LocalStack: docker compose down')


if __name__ == '__main__':
    run_cloud_system()
