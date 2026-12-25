"""Полная проверка лабораторной на компьютере с Docker Desktop."""
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parent


def main():
    commands = [['start_localstack.py'], ['cloud_client.py'], ['cloud_pipeline.py'],
                ['run_cloud_system.py'], ['-m', 'pytest', 'tests/', '-v'],
                ['-m', 'pytest', 'checks/', '-v']]
    for index, args in enumerate(commands, 1):
        print(f'\n=== Проверка {index}/{len(commands)}: python {" ".join(args)} ===', flush=True)
        result = subprocess.run([sys.executable, *args], cwd=ROOT)
        if result.returncode:
            print('Проверка не пройдена. Исправьте ошибку выше и повторите запуск.')
            return result.returncode
    print('\nВСЕ ПРОВЕРКИ УСПЕШНО ПРОЙДЕНЫ')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
