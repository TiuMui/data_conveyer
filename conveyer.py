import asyncio as asn
from random import uniform

from constants import TOTAL_ITEMS, WORKERS_COUNT


async def generate_data(output_queue, items_count):
    """Имитирует получение сырых данных."""

    for item_id in range(items_count):
        item = {'id': item_id, 'status': 'raw'}

        await asn.sleep(uniform(0, 0.5))
        print(f'[ГЕНЕРАТОР] Сгенерированы данные: {item}')

        await output_queue.put(item)


async def process_data(worker_id, input_queue, output_queue):
    """Обрабатывает сырые данные."""

    while True:
        item = await input_queue.get()

        await asn.sleep(uniform(0.1, 1.0))
        item['status'] = 'processed'
        print(f'[ОБРАБОТЧИК {worker_id}] Обработаны данные: {item}')

        await output_queue.put(item)


async def aggregate_results(input_queue, items_count):
    """Выводит на экран обрабортанные данные."""

    for _ in range(items_count):
        item = await input_queue.get()
        print(f'[АГРЕГАТОР] Получен результат: {item}')


async def main():
    """Запускает, координирует и завершает конвейер."""

    raw_data_queue = asn.Queue()
    processed_data_queue = asn.Queue()

    agregator_task = asn.create_task(
        aggregate_results(
            input_queue=processed_data_queue,
            items_count=TOTAL_ITEMS
        )
    )

    worker_tasks = []
    for id in range(WORKERS_COUNT):
        task = asn.create_task(
            process_data(
                worker_id=id,
                input_queue=raw_data_queue,
                output_queue=processed_data_queue
            )
        )
        worker_tasks.append(task)

    await generate_data(
        output_queue=raw_data_queue,
        items_count=TOTAL_ITEMS
    )

    await agregator_task

    for task in worker_tasks:
        task.cancel()

    await asn.gather(*worker_tasks, return_exceptions=True)


if __name__ == '__main__':
    asn.run(main())
