"""Мониторинг новых файлов и сообщений, подсчет метрик."""
import time
from datetime import datetime
from threading import Event, Thread
from cloud_client import CloudDataClient


class CloudMonitor:
    def __init__(self, use_localstack=True, client=None):
        self.client = client if client is not None else CloudDataClient(use_localstack)
        self.metrics = dict(s3_operations=0, sqs_messages_sent=0, sqs_messages_received=0,
                            errors=0, start_time=datetime.now())
        self.last_files = set()

    def check_s3_once(self, bucket_name, queue_url):
        try:
            current = set(self.client.list_bucket_files(bucket_name, strict=True))
            self.metrics['s3_operations'] += 1
            self.last_files.intersection_update(current)
            for filename in sorted(current - self.last_files):
                print(f'Новый файл: {filename}')
                message = {'event_type': 'NEW_S3_FILE', 'bucket': bucket_name,
                           'filename': filename, 'timestamp': datetime.now().isoformat()}
                if not self.client.send_message(queue_url, message):
                    raise RuntimeError('Не удалось отправить уведомление')
                self.last_files.add(filename)
                self.metrics['sqs_messages_sent'] += 1
        except Exception as error:
            self.metrics['errors'] += 1
            print(f'Ошибка мониторинга S3: {error}')

    def check_sqs_once(self, queue_url, wait_seconds=1):
        try:
            messages = self.client.receive_messages(queue_url, wait_seconds=wait_seconds, strict=True)
            for message in messages:
                self.process_monitoring_message(message['body'])
                if not self.client.delete_message(queue_url, message['receipt_handle']):
                    raise RuntimeError('Не удалось удалить сообщение')
                self.metrics['sqs_messages_received'] += 1
        except Exception as error:
            self.metrics['errors'] += 1
            print(f'Ошибка мониторинга SQS: {error}')

    def monitor_s3_bucket(self, bucket_name, check_interval=15, stop_event=None, queue_url=None):
        stop = stop_event if stop_event is not None else Event()
        queue_url = queue_url or self.client.create_queue('monitoring-queue')
        if not queue_url:
            raise RuntimeError('Не создана очередь мониторинга')
        print(f'Мониторинг S3: {bucket_name}')
        while not stop.is_set():
            self.check_s3_once(bucket_name, queue_url)
            stop.wait(check_interval)

    def monitor_sqs_queue(self, queue_url, check_interval=10, stop_event=None):
        stop = stop_event if stop_event is not None else Event()
        print(f'Мониторинг SQS: {queue_url}')
        while not stop.is_set():
            self.check_sqs_once(queue_url)
            stop.wait(check_interval)

    def process_monitoring_message(self, message):
        event = message.get('event_type')
        if event == 'NEW_S3_FILE':
            print(f'АЛЕРТ: обнаружен новый файл {message["filename"]}')
        elif event == 'RAW_DATA_UPLOADED':
            print(f'Загружено записей: {message["record_count"]}')
        elif event == 'DATA_PROCESSED':
            print(f'Данные обработаны: {message["output_file"]}')

    def print_metrics(self):
        uptime = (datetime.now() - self.metrics['start_time']).total_seconds()
        print('\nМЕТРИКИ МОНИТОРИНГА:')
        print(f'Uptime: {uptime:.1f} секунд')
        print(f'S3 операций: {self.metrics["s3_operations"]}')
        print(f'SQS сообщений отправлено: {self.metrics["sqs_messages_sent"]}')
        print(f'SQS сообщений получено: {self.metrics["sqs_messages_received"]}')
        print(f'Ошибок: {self.metrics["errors"]}')
        print(f'Операций в секунду: {self.metrics["s3_operations"] / max(uptime, 0.001):.2f}')


if __name__ == '__main__':
    monitor = CloudMonitor()
    assert monitor.client.create_bucket('raw-data-bucket')
    queue = monitor.client.create_queue('monitoring-queue')
    assert queue
    stop = Event()
    threads = [Thread(target=monitor.monitor_s3_bucket, args=('raw-data-bucket', 3, stop, queue)),
               Thread(target=monitor.monitor_sqs_queue, args=(queue, 2, stop))]
    for thread in threads:
        thread.start()
    try:
        while not stop.wait(5):
            monitor.print_metrics()
    except KeyboardInterrupt:
        stop.set()
    finally:
        for thread in threads:
            thread.join()
        monitor.print_metrics()
