"""Пайплайн: генерация, загрузка, обработка и уведомления."""
import random
import time
from datetime import datetime
from uuid import uuid4
import pandas as pd
from cloud_client import CloudDataClient


class CloudDataPipeline:
    def __init__(self, use_localstack=True, suffix='', client=None):
        self.client = client if client is not None else CloudDataClient(use_localstack)
        self.raw_bucket = 'raw-data-bucket' + suffix
        self.processed_bucket = 'processed-data-bucket' + suffix
        self.setup_infrastructure(suffix)

    def setup_infrastructure(self, suffix=''):
        if not self.client.create_bucket(self.raw_bucket) or not self.client.create_bucket(self.processed_bucket):
            raise RuntimeError('Не удалось создать S3 buckets')
        self.notification_queue = self.client.create_queue('data-processing-queue' + suffix)
        if not self.notification_queue:
            raise RuntimeError('Не удалось создать SQS очередь')
        print('Инфраструктура настроена')

    def generate_sample_data(self, num_records=100):
        departments = ['IT', 'HR', 'Finance', 'Marketing', 'Sales']
        data = pd.DataFrame([{'employee_id': i + 1, 'name': f'Employee_{i+1}',
            'department': random.choice(departments), 'salary': random.randint(30000, 100000),
            'join_date': f'202{random.randint(0,3)}-{random.randint(1,12):02d}-{random.randint(1,28):02d}',
            'performance_score': round(random.uniform(1, 5), 2)} for i in range(num_records)],
            columns=['employee_id', 'name', 'department', 'salary', 'join_date', 'performance_score'])
        print(f'Сгенерировано {len(data)} записей')
        return data

    def upload_raw_data(self, dataframe, filename):
        if not self.client.upload_csv_to_s3(dataframe, self.raw_bucket, f'raw/{filename}'):
            return False
        return bool(self.client.send_message(self.notification_queue, {
            'event_type': 'RAW_DATA_UPLOADED', 'bucket': self.raw_bucket,
            'filename': f'raw/{filename}', 'timestamp': datetime.now().isoformat(),
            'record_count': len(dataframe)}))

    def process_data(self, input_filename, output_filename):
        print(f'Обрабатываем данные: {input_filename} -> {output_filename}')
        raw = self.client.download_csv_from_s3(self.raw_bucket, f'raw/{input_filename}')
        if raw is None:
            return False
        data = raw.copy()
        data['salary_category'] = data['salary'].apply(lambda x: 'Low' if x < 50000 else 'Medium' if x < 80000 else 'High')
        data['experience_years'] = 2024 - pd.to_datetime(data['join_date']).dt.year
        data['name'] = data['name'].str.strip()
        stats = data.groupby('department').agg(avg_salary=('salary', 'mean'),
            min_salary=('salary', 'min'), max_salary=('salary', 'max'),
            avg_performance=('performance_score', 'mean')).round(2).reset_index()
        if not self.client.upload_csv_to_s3(data, self.processed_bucket, f'processed/{output_filename}'):
            return False
        if not self.client.upload_csv_to_s3(stats, self.processed_bucket, 'stats/department_stats.csv'):
            return False
        print('Данные обработаны')
        return bool(self.client.send_message(self.notification_queue, {
            'event_type': 'DATA_PROCESSED', 'input_file': input_filename, 'output_file': output_filename,
            'timestamp': datetime.now().isoformat(), 'record_count': len(data)}))

    def monitor_queue(self, duration_seconds=10, expected_messages=None):
        deadline = time.monotonic() + duration_seconds
        count = 0
        while time.monotonic() < deadline:
            for message in self.client.receive_messages(self.notification_queue, wait_seconds=1, strict=True):
                print(f'Получено событие: {message["body"]}')
                if not self.client.delete_message(self.notification_queue, message['receipt_handle']):
                    raise RuntimeError('Не удалось удалить сообщение')
                count += 1
            if expected_messages is not None and count >= expected_messages:
                break
        print(f'Обработано сообщений: {count}')
        return count

    def run_full_pipeline(self):
        print('Запускаем полный облачный пайплайн...')
        data = self.generate_sample_data(50)
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S') + '_' + uuid4().hex[:6]
        input_filename = f'employees_{timestamp}.csv'
        output_filename = f'processed_employees_{timestamp}.csv'
        if not self.upload_raw_data(data, input_filename):
            raise RuntimeError('Ошибка загрузки сырых данных или уведомления')
        if not self.process_data(input_filename, output_filename):
            raise RuntimeError('Ошибка обработки данных или уведомления')
        count = self.monitor_queue(10, expected_messages=2)
        if count < 2:
            raise RuntimeError('Не получены два сообщения пайплайна')
        print('\nРЕЗУЛЬТАТЫ ПАЙПЛАЙНА:')
        self.client.list_bucket_files(self.raw_bucket, strict=True)
        self.client.list_bucket_files(self.processed_bucket, strict=True)
        print('Пайплайн завершен!')
        return input_filename, output_filename


if __name__ == '__main__':
    CloudDataPipeline().run_full_pipeline()
